#!/bin/sh
set -e

# Remove any orphaned download temp files left behind by previous crashes/restarts
rm -f /tmp/mandala_dl_* 2>/dev/null || true

exec /usr/local/bin/mandala_backend_rust
