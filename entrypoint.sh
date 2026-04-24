#!/bin/sh
# entrypoint.sh - Pastikan direktori data ada dan bisa ditulis sebelum memulai app

set -e

DATA_DIR=$(dirname "${DB_PATH:-/app/data/events.db}")

# Buat direktori jika belum ada
mkdir -p "$DATA_DIR"

echo "INFO: Data directory: $DATA_DIR"
echo "INFO: DB path: ${DB_PATH:-/app/data/events.db}"

# Jalankan aplikasi
exec python -m uvicorn src.main:app --host 0.0.0.0 --port 8080 --workers 1
