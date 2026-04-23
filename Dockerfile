# ─── Aggregator Service Dockerfile ────────────────────────────────────────────
#
# Multi-stage best practices:
# 1. Gunakan python:3.11-slim untuk image minimal (tidak perlu dev tools)
# 2. Non-root user (appuser) untuk keamanan
# 3. Layer caching: copy requirements.txt dulu sebelum src/ agar
#    rebuild tidak download ulang dependency saat kode berubah

FROM python:3.11-slim

# Metadata image
LABEL maintainer="rayhan.marcello@student.example.com"
LABEL description="Pub-Sub Log Aggregator dengan Idempotent Consumer"
LABEL version="1.0.0"

# Set working directory
WORKDIR /app

# Buat non-root user untuk keamanan
# --disabled-password: tidak perlu password untuk login shell
# --gecos '': skip pertanyaan user info interaktif
RUN adduser --disabled-password --gecos '' appuser \
    && chown -R appuser:appuser /app

# Buat direktori data untuk SQLite dengan permission yang benar
RUN mkdir -p /app/data && chown -R appuser:appuser /app/data

# Install dependencies SEBELUM copy source code
# → Layer ini di-cache selama requirements.txt tidak berubah
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY src/ ./src/

# Ubah ownership semua file ke appuser
RUN chown -R appuser:appuser /app

# Switch ke non-root user
USER appuser

# Expose port yang digunakan uvicorn
EXPOSE 8080

# Health check untuk Docker Compose depends_on condition
HEALTHCHECK --interval=10s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')" || exit 1

# Jalankan aplikasi menggunakan uvicorn
# --host 0.0.0.0: listen pada semua interface (diperlukan dalam container)
# --workers 1: single worker untuk menjaga state asyncio queue tetap konsisten
CMD ["python", "-m", "uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8080", "--workers", "1"]
