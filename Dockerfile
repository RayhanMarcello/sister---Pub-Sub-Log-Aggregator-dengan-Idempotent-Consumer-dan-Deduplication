# ─── Aggregator Service Dockerfile ────────────────────────────────────────────
#
# Perbaikan: Menggunakan entrypoint.sh untuk memastikan direktori /app/data
# selalu ada sebelum aplikasi start, mengatasi masalah permission saat
# volume di-mount dari Docker host (direktori host dimiliki root).
#
# Strategi:
# 1. Image berjalan sebagai root (default python:3.11-slim)
# 2. Entrypoint membuat /app/data jika belum ada (bisa karena jalan sebagai root)
# 3. Lalu langsung exec uvicorn

FROM python:3.11-slim

# Metadata image
LABEL maintainer="rayhan.marcello@student.example.com"
LABEL description="Pub-Sub Log Aggregator dengan Idempotent Consumer"
LABEL version="1.0.0"

# Set working directory
WORKDIR /app

# Install dependencies SEBELUM copy source code
# → Layer ini di-cache selama requirements.txt tidak berubah
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code dan entrypoint
COPY src/ ./src/
COPY entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

# Buat direktori data default
RUN mkdir -p /app/data

# Expose port yang digunakan uvicorn
EXPOSE 8080

# Health check untuk Docker Compose depends_on condition
HEALTHCHECK --interval=10s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')" || exit 1

# Jalankan via entrypoint — entrypoint akan buat /app/data lalu jalankan uvicorn
ENTRYPOINT ["/app/entrypoint.sh"]

