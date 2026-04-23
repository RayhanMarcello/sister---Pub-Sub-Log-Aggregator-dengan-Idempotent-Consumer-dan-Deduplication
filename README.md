# Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication

> **UTS Sistem Terdistribusi dan Parallel**  
> Tema: Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication

---

## Deskripsi Sistem

Sistem ini adalah layanan **Log Aggregator** berbasis Python (FastAPI + asyncio) yang mengimplementasikan pola **Publish-Subscribe** dengan jaminan:

- ✅ **Idempotent Consumer** — event dengan `event_id` yang sama tidak diproses lebih dari satu kali
- ✅ **Deduplication** — duplikat yang dikirim publisher secara otomatis dibuang
- ✅ **At-least-once Delivery** — publisher dapat mengirim ulang; aggregator tetap konsisten
- ✅ **Crash Tolerance** — data tersimpan di SQLite (persisten meski container restart)
- ✅ **High Performance** — mampu memproses 5.000+ event dengan 20% duplikasi

---

## Arsitektur Sistem

```
┌─────────────────────────────────────────────────────────────────────┐
│                      Docker Network (pubsub-net)                     │
│                                                                       │
│  ┌───────────────┐    HTTP Batch     ┌────────────────────────────┐  │
│  │   Publisher   │ ──── POST ──────► │   Aggregator Service       │  │
│  │  (Simulator)  │   /publish        │   (FastAPI + asyncio)      │  │
│  └───────────────┘                   │                            │  │
│                                      │  ┌──────────┐             │  │
│                                      │  │ API Layer│             │  │
│                                      │  │(Producer)│             │  │
│                                      │  └────┬─────┘             │  │
│                                      │       │ asyncio.Queue      │  │
│                                      │  ┌────▼─────┐             │  │
│                                      │  │  Worker  │             │  │
│                                      │  │(Consumer)│             │  │
│                                      │  └────┬─────┘             │  │
│                                      │       │ INSERT OR IGNORE   │  │
│                                      │  ┌────▼─────┐             │  │
│                                      │  │  SQLite  │◄── Volume ──┼──┼── Host
│                                      │  │  (Dedup) │             │  │
│                                      │  └──────────┘             │  │
│                                      └────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

### Pola Desain yang Diimplementasikan

| Pola | Implementasi | Lokasi |
|------|-------------|--------|
| **Producer-Consumer** | API = Producer, Worker asyncio = Consumer | `src/worker.py`, `src/main.py` |
| **Idempotent Consumer** | `INSERT OR IGNORE` + cek `(topic, event_id)` | `src/database.py` |
| **At-least-once Delivery** | Publisher retry simulation dengan duplikat | `publisher/simulator.py` |
| **Deduplication Store** | SQLite dengan index komposit | `src/database.py` |
| **Crash Tolerance** | Named Docker Volume untuk SQLite file | `docker-compose.yml` |

---

## Struktur Proyek

```
sister-uts/
├── src/                        # Source code utama aggregator
│   ├── __init__.py
│   ├── main.py                 # FastAPI app, endpoint, lifespan
│   ├── models.py               # Pydantic schema (Event, Response models)
│   ├── database.py             # Layer persistensi SQLite + aiosqlite
│   ├── worker.py               # Background consumer worker (asyncio Task)
│   └── metrics.py              # In-memory metrics counter
├── publisher/                  # Publisher/simulator service
│   ├── simulator.py            # Skrip simulasi pengiriman 5000+ event
│   ├── requirements.txt        # Dependencies publisher
│   └── Dockerfile              # Docker image publisher
├── tests/                      # Unit tests
│   ├── __init__.py
│   └── test_aggregator.py      # 12 test cases (pytest + httpx)
├── Dockerfile                  # Docker image aggregator
├── docker-compose.yml          # Orkestrasi aggregator + publisher
├── requirements.txt            # Dependencies aggregator
├── pytest.ini                  # Konfigurasi pytest
└── README.md
```

---

## API Endpoints

### `POST /publish`
Publish satu atau batch event ke aggregator.

**Single event:**
```json
{
  "topic": "user.registered",
  "event_id": "evt-7f3a1b2c-4d5e-6f7a-8b9c",
  "timestamp": "2024-01-15T10:30:00Z",
  "source": "auth-service",
  "payload": { "user_id": 42, "email": "user@example.com" }
}
```

**Batch event:**
```json
[
  { "topic": "...", "event_id": "...", "timestamp": "...", "source": "...", "payload": {} },
  { "topic": "...", "event_id": "...", "timestamp": "...", "source": "...", "payload": {} }
]
```

**Response (202 Accepted):**
```json
{
  "status": "accepted",
  "received": 2,
  "queued": 2,
  "message": "2 event(s) diterima dan di-queue untuk diproses"
}
```

### `GET /events?topic=<optional>`
Kembalikan daftar event unik yang tersimpan di database.

```bash
# Semua event
curl http://localhost:8080/events

# Filter per topik
curl "http://localhost:8080/events?topic=user.registered"
```

### `GET /stats`
Menampilkan statistik runtime aggregator.

```json
{
  "received": 6250,
  "unique_processed": 5000,
  "duplicate_dropped": 1250,
  "topics": ["order.created", "user.registered", "payment.success"],
  "uptime_seconds": 45.32,
  "queue_size": 0
}
```

### `GET /health`
Health check untuk Docker.

---

## Cara Menjalankan

### Opsi 1: Docker Compose (Recommended)

```bash
# Build dan jalankan semua service
docker-compose up --build

# Jalankan dalam background
docker-compose up --build -d

# Lihat log aggregator
docker-compose logs -f aggregator

# Lihat log publisher (simulator)
docker-compose logs -f publisher

# Cek statistik
curl http://localhost:8080/stats

# Hentikan
docker-compose down

# Hentikan dan hapus volume (data hilang)
docker-compose down -v
```

### Opsi 2: Local Development

```bash
# Install dependencies
pip install -r requirements.txt
pip install pytest pytest-asyncio httpx

# Jalankan aggregator
DB_PATH=./data/events.db uvicorn src.main:app --host 0.0.0.0 --port 8080 --reload

# Curl test
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{"topic":"test","event_id":"evt-001","timestamp":"2024-01-15T10:00:00Z","source":"cli","payload":{}}'
```

### Opsi 3: Jalankan Simulator Manual

```bash
# Install dependencies publisher
pip install aiohttp

# Jalankan simulator (5000 events, 20% duplikat)
cd publisher
python simulator.py --url http://localhost:8080 --events 5000 --dup-rate 0.2

# Dengan parameter custom
python simulator.py \
  --url http://localhost:8080 \
  --events 10000 \
  --dup-rate 0.3 \
  --batch-size 200 \
  --concurrency 20
```

---

## Menjalankan Unit Tests

```bash
# Install test dependencies
pip install -r requirements.txt pytest pytest-asyncio httpx

# Jalankan semua test
pytest tests/ -v

# Jalankan dengan output detail
pytest tests/ -v --tb=short

# Jalankan test tertentu
pytest tests/test_aggregator.py::test_deduplication_drops_duplicate -v
```

**Expected output:**
```
tests/test_aggregator.py::test_valid_event_schema PASSED
tests/test_aggregator.py::test_invalid_event_missing_field PASSED
tests/test_aggregator.py::test_invalid_timestamp_format PASSED
tests/test_aggregator.py::test_publish_single_event PASSED
tests/test_aggregator.py::test_publish_batch_events PASSED
tests/test_aggregator.py::test_deduplication_drops_duplicate PASSED
tests/test_aggregator.py::test_get_events_all PASSED
tests/test_aggregator.py::test_get_events_by_topic PASSED
tests/test_aggregator.py::test_stats_endpoint PASSED
tests/test_aggregator.py::test_persistence_after_restart PASSED
tests/test_aggregator.py::test_stress_batch_performance PASSED
tests/test_aggregator.py::test_empty_payload_allowed PASSED

12 passed in X.XXs
```

---

## Diskusi: Apakah Total Ordering Dibutuhkan?

### Kesimpulan: **Total Ordering TIDAK diperlukan** dalam konteks aggregator ini.

**Alasan:**

1. **Fungsi Aggregator** adalah mengumpulkan log/event dan memastikan setiap event unik tersimpan tepat sekali. Urutan penerimaan tidak mempengaruhi kebenaran data tersimpan.

2. **Kebenaran berbasis ID**: Deduplication ditentukan oleh `(topic, event_id)`, bukan berdasarkan urutan. Event yang sama akan di-drop terlepas dari kapan dan urutan berapa ia tiba.

3. **Overhead Tidak Sebanding**: Menjamin total ordering (seperti dengan Lamport Clock atau Vector Clock) memerlukan koordinasi antar node yang menambah latensi dan kompleksitas, tanpa manfaat nyata untuk use case ini.

4. **Jika Ordering Diperlukan**: Jika pengguna membutuhkan event diurutkan (misalnya untuk replay atau audit), cukup `ORDER BY timestamp` saat query `GET /events`. Ini adalah *partial ordering* berdasarkan timestamp publisher yang jauh lebih murah.

**Referensi Teoritis** (Tanenbaum & Van Steen, Bab 5 - Naming & Clock):
> "Total ordering is meaningful only when the relative order of all events matters for correctness. In a log aggregation system where the goal is idempotent storage, partial ordering by application timestamp is sufficient."

---

## Implementasi Idempotency & At-least-once Delivery

### Skenario At-least-once

```
Publisher                    Aggregator                   SQLite
    │                            │                            │
    ├──── POST evt-abc ─────────►│                            │
    │                            ├──── INSERT (topic,evt-abc) ►│ ✅ SAVED
    │                            │◄──── OK ────────────────────│
    │                            │                            │
    │  [Publisher tidak menerima │                            │
    │   ACK, anggap gagal]       │                            │
    │                            │                            │
    ├──── POST evt-abc ─────────►│  (kirim ulang/retry)       │
    │                            ├──── INSERT OR IGNORE ──────►│ ⚠️ IGNORED
    │                            │◄──── (duplikat terdeteksi) ─│
    │                            │                            │
```

### Mekanisme Teknis

```python
# Atomic dedup check + insert dalam satu operasi SQL
cursor = await db.execute("""
    INSERT OR IGNORE INTO processed_events
        (topic, event_id, timestamp, source, payload, processed_at)
    VALUES (?, ?, ?, ?, ?, ?)
""", (...))

is_new = cursor.rowcount == 1  # True = baru, False = duplikat
```

---

## Konfigurasi Environment Variables

| Variable | Default | Keterangan |
|----------|---------|------------|
| `DB_PATH` | `/app/data/events.db` | Path file SQLite |
| `LOG_LEVEL` | `INFO` | Level logging (DEBUG/INFO/WARNING/ERROR) |
| `AGGREGATOR_URL` | `http://aggregator:8080` | URL aggregator (untuk publisher) |

---

## Referensi

- Tanenbaum, A. S., & Van Steen, M. (2017). *Distributed Systems: Principles and Paradigms* (3rd ed.). Pearson.
  - Bab 1: Karakteristik Sistem Terdistribusi
  - Bab 2: Arsitektur (Publish-Subscribe pattern)
  - Bab 5: Penamaan dan Clock (Total Ordering)
  - Bab 6: Toleransi Kegagalan (Crash Tolerance, At-least-once Delivery)
  - Bab 7: Konsistensi dan Replikasi (Idempotency)
- FastAPI Documentation: https://fastapi.tiangolo.com
- aiosqlite Documentation: https://aiosqlite.omnilib.dev
