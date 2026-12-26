use aes::Aes256;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use cbc::cipher::{block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::distributions::Alphanumeric;
use rand::rngs::OsRng;
use rand::{Rng, RngCore};
use scrypt::{scrypt, Params as ScryptParams};
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;

type Aes256CbcEnc = cbc::Encryptor<Aes256>;
type Aes256CbcDec = cbc::Decryptor<Aes256>;
type HmacSha256 = Hmac<Sha256>;

pub fn derive_encryption_key(secret: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    let digest = hasher.finalize();
    let mut key = [0u8; 32];
    key.copy_from_slice(&digest);
    key
}

/// Deterministic AES-256-CBC encryption using HMAC-SHA256-derived IV (prefix `ENC:U:`).
/// Byte-for-byte compatible with Python `api.py::encrypt_username`.
pub fn encrypt_username(username: &str, secret: &str) -> String {
    if username.is_empty() || username.starts_with("ENC:U:") {
        return username.to_string();
    }
    let key = derive_encryption_key(secret);
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC accepts any key size");
    mac.update(username.as_bytes());
    let mac_bytes = mac.finalize().into_bytes();
    let mut iv = [0u8; 16];
    iv.copy_from_slice(&mac_bytes[..16]);

    let ct = Aes256CbcEnc::new(&key.into(), &iv.into())
        .encrypt_padded_vec_mut::<Pkcs7>(username.as_bytes());

    let mut enc_bytes = Vec::with_capacity(16 + ct.len());
    enc_bytes.extend_from_slice(&iv);
    enc_bytes.extend_from_slice(&ct);

    format!("ENC:U:{}", BASE64.encode(enc_bytes))
}

/// Decrypts `ENC:U:` values produced by either Python `api.py` or Rust.
pub fn decrypt_username(enc_username: &str, secret: &str) -> String {
    if !enc_username.starts_with("ENC:U:") {
        return enc_username.to_string();
    }
    decrypt_aes_payload(&enc_username[6..], secret).unwrap_or_else(|| enc_username.to_string())
}

/// Non-deterministic AES-256-CBC encryption with random 16-byte IV (prefix `ENC:P:`).
/// Byte-for-byte compatible with Python `api.py::encrypt_password_hash`.
pub fn encrypt_password_hash(pwd_hash: &str, secret: &str) -> String {
    if pwd_hash.is_empty() || pwd_hash.starts_with("ENC:P:") {
        return pwd_hash.to_string();
    }
    let key = derive_encryption_key(secret);
    let mut iv = [0u8; 16];
    OsRng.fill_bytes(&mut iv);

    let ct = Aes256CbcEnc::new(&key.into(), &iv.into())
        .encrypt_padded_vec_mut::<Pkcs7>(pwd_hash.as_bytes());

    let mut enc_bytes = Vec::with_capacity(16 + ct.len());
    enc_bytes.extend_from_slice(&iv);
    enc_bytes.extend_from_slice(&ct);

    format!("ENC:P:{}", BASE64.encode(enc_bytes))
}

/// Decrypts `ENC:P:` values produced by either Python `api.py` or Rust.
pub fn decrypt_password_hash(enc_pwd_hash: &str, secret: &str) -> String {
    if !enc_pwd_hash.starts_with("ENC:P:") {
        return enc_pwd_hash.to_string();
    }
    decrypt_aes_payload(&enc_pwd_hash[6..], secret).unwrap_or_else(|| enc_pwd_hash.to_string())
}

fn decrypt_aes_payload(raw_b64: &str, secret: &str) -> Option<String> {
    let enc_bytes = BASE64.decode(raw_b64).ok()?;
    if enc_bytes.len() < 17 {
        return None;
    }
    let mut iv = [0u8; 16];
    iv.copy_from_slice(&enc_bytes[..16]);
    let ct = &enc_bytes[16..];
    let key = derive_encryption_key(secret);

    let pt = Aes256CbcDec::new(&key.into(), &iv.into())
        .decrypt_padded_vec_mut::<Pkcs7>(ct)
        .ok()?;
    String::from_utf8(pt).ok()
}

/// Generates a Werkzeug 3.x compatible password hash:
/// `scrypt:32768:8:1$<16-char-alnum-salt>$<128-char-hex-digest>`
pub fn generate_password_hash(password: &str) -> String {
    let salt: String = OsRng
        .sample_iter(&Alphanumeric)
        .take(16)
        .map(char::from)
        .collect();

    // N = 32768 = 2^15, r = 8, p = 1, dklen = 64
    let params = ScryptParams::new(15, 8, 1, 64).expect("valid scrypt params");
    let mut dk = [0u8; 64];
    scrypt(password.as_bytes(), salt.as_bytes(), &params, &mut dk)
        .expect("scrypt hashing should succeed");

    format!("scrypt:32768:8:1${}${}", salt, hex::encode(dk))
}

/// Verifies a password against a Werkzeug-generated hash (`scrypt:...` or `pbkdf2:...`).
pub fn verify_password_hash(stored_hash: &str, password: &str) -> bool {
    let parts: Vec<&str> = stored_hash.split('$').collect();
    if parts.len() != 3 {
        return false;
    }
    let (method, salt, expected_hex) = (parts[0], parts[1], parts[2]);
    let expected_bytes = match hex::decode(expected_hex) {
        Ok(b) if !b.is_empty() => b,
        _ => return false,
    };

    let method_parts: Vec<&str> = method.split(':').collect();
    match method_parts.first().copied() {
        Some("scrypt") => {
            let n: u64 = method_parts
                .get(1)
                .and_then(|s| s.parse().ok())
                .unwrap_or(32768);
            let r: u32 = method_parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(8);
            let p: u32 = method_parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(1);

            if !n.is_power_of_two() || n == 0 {
                return false;
            }
            let log_n = n.trailing_zeros() as u8;
            let params = match ScryptParams::new(log_n, r, p, expected_bytes.len()) {
                Ok(p) => p,
                Err(_) => return false,
            };
            let mut actual = vec![0u8; expected_bytes.len()];
            if scrypt(password.as_bytes(), salt.as_bytes(), &params, &mut actual).is_err() {
                return false;
            }
            bool::from(actual.ct_eq(&expected_bytes))
        }
        Some("pbkdf2") => {
            let hash_name = method_parts.get(1).copied().unwrap_or("sha256");
            let iterations: u32 = method_parts
                .get(2)
                .and_then(|s| s.parse().ok())
                .unwrap_or(600_000);
            let mut actual = vec![0u8; expected_bytes.len()];
            match hash_name {
                "sha256" => {
                    pbkdf2_hmac::<Sha256>(password.as_bytes(), salt.as_bytes(), iterations, &mut actual);
                }
                "sha512" => {
                    pbkdf2_hmac::<Sha512>(password.as_bytes(), salt.as_bytes(), iterations, &mut actual);
                }
                _ => return false,
            }
            bool::from(actual.ct_eq(&expected_bytes))
        }
        _ => false,
    }
}

/// Constant-time comparison for API keys (equivalent to Python's `hmac.compare_digest`).
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}
