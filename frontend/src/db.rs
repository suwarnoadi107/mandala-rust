use std::time::Duration;

use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use utoipa::ToSchema;

use crate::config::AppConfig;
use crate::crypto::{
    decrypt_password_hash, decrypt_username, encrypt_password_hash, encrypt_username,
    generate_password_hash,
};

pub type DbPool = Pool<SqliteConnectionManager>;

#[derive(Debug, Clone)]
pub struct UserAuthRecord {
    pub password_hash: String,
    pub role: String,
    pub is_active: bool,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UserInfo {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub is_active: bool,
    pub created_at: Option<String>,
}

#[derive(Debug)]
pub enum DbError {
    AlreadyExists,
    NotFound,
    Other(String),
}

pub fn create_pool(db_path: &str) -> Result<DbPool, String> {
    let manager = SqliteConnectionManager::file(db_path).with_init(|conn| {
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(())
    });
    Pool::builder()
        .max_size(16)
        .build(manager)
        .map_err(|e| format!("Failed to create SQLite pool: {e}"))
}

/// Initializes `users` table, auto-migrates plaintext entries to AES-256-CBC (`ENC:U:` / `ENC:P:`),
/// and seeds default accounts identically to Python `api.py::init_db`.
pub fn init_db(pool: &DbPool, cfg: &AppConfig) -> Result<(), String> {
    let conn = pool.get().map_err(|e| e.to_string())?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            role TEXT NOT NULL DEFAULT 'user',
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        "#,
    )
    .map_err(|e| format!("Failed to create users table: {e}"))?;

    // Migration: Encrypt any unencrypted existing records
    let rows: Vec<(i64, String, String)> = {
        let mut stmt = conn
            .prepare("SELECT id, username, password_hash FROM users")
            .map_err(|e| e.to_string())?;
        let iter = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .map_err(|e| e.to_string())?;
        iter.collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?
    };

    for (row_id, raw_u, raw_p) in rows {
        let mut needs_update = false;
        let enc_u = if !raw_u.starts_with("ENC:U:") {
            needs_update = true;
            encrypt_username(&raw_u, &cfg.db_encryption_key)
        } else {
            raw_u
        };
        let enc_p = if !raw_p.starts_with("ENC:P:") {
            needs_update = true;
            encrypt_password_hash(&raw_p, &cfg.db_encryption_key)
        } else {
            raw_p
        };
        if needs_update {
            conn.execute(
                "UPDATE users SET username = ?1, password_hash = ?2 WHERE id = ?3",
                params![enc_u, enc_p, row_id],
            )
            .map_err(|e| e.to_string())?;
        }
    }

    // Seed default accounts if table is empty
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM users", [], |row| row.get(0))
        .map_err(|e| e.to_string())?;

    if count == 0 {
        let defaults = [
            (
                &cfg.default_admin_username,
                &cfg.default_admin_password,
                "admin",
            ),
            (
                &cfg.default_super_admin_username,
                &cfg.default_super_admin_password,
                "super_admin",
            ),
            (&cfg.default_user_username, &cfg.default_user_password, "user"),
        ];
        for (uname, pwd, role) in defaults {
            let enc_u = encrypt_username(uname, &cfg.db_encryption_key);
            let enc_p = encrypt_password_hash(&generate_password_hash(pwd), &cfg.db_encryption_key);
            conn.execute(
                "INSERT INTO users (username, password_hash, role) VALUES (?1, ?2, ?3)",
                params![enc_u, enc_p, role],
            )
            .map_err(|e| e.to_string())?;
        }
    }

    // Ensure super_admin exists if DB was initialized previously
    let enc_super = encrypt_username(&cfg.default_super_admin_username, &cfg.db_encryption_key);
    let super_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM users WHERE username = ?1",
            params![enc_super],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    if super_count == 0 {
        let enc_p = encrypt_password_hash(
            &generate_password_hash(&cfg.default_super_admin_password),
            &cfg.db_encryption_key,
        );
        conn.execute(
            "INSERT INTO users (username, password_hash, role) VALUES (?1, ?2, ?3)",
            params![enc_super, enc_p, "super_admin"],
        )
        .map_err(|e| e.to_string())?;
    }

    Ok(())
}

pub fn find_user_for_login(
    pool: &DbPool,
    username: &str,
    encryption_key: &str,
) -> Result<Option<UserAuthRecord>, DbError> {
    let conn = pool.get().map_err(|e| DbError::Other(e.to_string()))?;
    let enc_u = encrypt_username(username, encryption_key);
    let row: Option<(String, String, i64)> = conn
        .query_row(
            "SELECT password_hash, role, is_active FROM users WHERE username = ?1",
            params![enc_u],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| DbError::Other(e.to_string()))?;

    Ok(row.map(|(enc_p, role, active)| UserAuthRecord {
        password_hash: decrypt_password_hash(&enc_p, encryption_key),
        role,
        is_active: active != 0,
    }))
}

pub fn create_user(
    pool: &DbPool,
    username: &str,
    password: &str,
    role: &str,
    encryption_key: &str,
) -> Result<(), DbError> {
    let conn = pool.get().map_err(|e| DbError::Other(e.to_string()))?;
    let enc_u = encrypt_username(username, encryption_key);
    let enc_p = encrypt_password_hash(&generate_password_hash(password), encryption_key);

    match conn.execute(
        "INSERT INTO users (username, password_hash, role) VALUES (?1, ?2, ?3)",
        params![enc_u, enc_p, role],
    ) {
        Ok(_) => Ok(()),
        Err(rusqlite::Error::SqliteFailure(err, _))
            if err.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            Err(DbError::AlreadyExists)
        }
        Err(e) => Err(DbError::Other(e.to_string())),
    }
}

pub fn list_users(pool: &DbPool, encryption_key: &str) -> Result<Vec<UserInfo>, DbError> {
    let conn = pool.get().map_err(|e| DbError::Other(e.to_string()))?;
    let mut stmt = conn
        .prepare("SELECT id, username, role, is_active, created_at FROM users")
        .map_err(|e| DbError::Other(e.to_string()))?;
    let rows = stmt
        .query_map([], |r| {
            let enc_u: String = r.get(1)?;
            let is_active: i64 = r.get(3)?;
            Ok(UserInfo {
                id: r.get(0)?,
                username: decrypt_username(&enc_u, encryption_key),
                role: r.get(2)?,
                is_active: is_active != 0,
                created_at: r.get(4)?,
            })
        })
        .map_err(|e| DbError::Other(e.to_string()))?;

    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| DbError::Other(e.to_string()))
}

pub fn delete_user(pool: &DbPool, username: &str, encryption_key: &str) -> Result<(), DbError> {
    let conn = pool.get().map_err(|e| DbError::Other(e.to_string()))?;
    let enc_u = encrypt_username(username, encryption_key);
    let affected = conn
        .execute("DELETE FROM users WHERE username = ?1", params![enc_u])
        .map_err(|e| DbError::Other(e.to_string()))?;
    if affected == 0 {
        Err(DbError::NotFound)
    } else {
        Ok(())
    }
}
