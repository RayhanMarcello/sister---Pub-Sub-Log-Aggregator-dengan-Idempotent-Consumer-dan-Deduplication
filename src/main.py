"""
main.py - FastAPI Application Entry Point

Arsitektur Sistem:
┌─────────────────────────────────────────────────────────────────┐
│                     Log Aggregator Service                       │
│                                                                  │
│  ┌──────────────┐     asyncio.Queue     ┌────────────────────┐  │
│  │  FastAPI API │ ──── put() ─────────► │  Background Worker │  │
│  │  Endpoints   │                       │  (Consumer Loop)   │  │
│  │              │                       │  - Dedup check     │  │
│  │  POST /pub.. │                       │  - SQLite persist  │  │
│  │  GET /events │ ◄── query DB ──────── │                    │  │
│  │  GET /stats  │                       └────────────────────┘  │
│  └──────────────┘                                               │
└─────────────────────────────────────────────────────────────────┘

Pola yang diimplementasikan:
1. Producer-Consumer: API = producer, worker = consumer
2. Idempotent Consumer: event_id yang sama tidak diproses dua kali
3. At-least-once delivery: publisher dapat retry; aggregator tetap idempotent
4. Crash Tolerance: SQLite menjaga state meskipun container restart
"""

import logging
import os
from contextlib import asynccontextmanager
from typing import List, Optional, Union

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

from .database import init_db, get_events_by_topic, get_all_topics, get_total_unique_count
from .metrics import metrics
from .models import Event, PublishResponse, EventRecord, StatsResponse
from .worker import enqueue_event, start_worker, stop_worker, get_queue_size

# ─── Logging Configuration ───────────────────────────────────────────────────
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, log_level, logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S"
)
logger = logging.getLogger("aggregator")


# ─── Application Lifespan ────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifecycle manager aplikasi:
    - Startup: inisialisasi DB dan mulai background worker
    - Shutdown: hentikan worker dengan graceful, proses sisa event di queue
    """
    logger.info("🚀 Starting Log Aggregator Service...")

    # Inisialisasi database (buat tabel & index jika belum ada)
    await init_db()
    logger.info("✅ Database initialized")

    # Mulai background worker sebagai asyncio task
    await start_worker()
    logger.info("✅ Background worker started")

    logger.info("📡 Log Aggregator ready — accepting events!")
    yield

    # Graceful shutdown
    logger.info("⏹️  Shutting down — processing remaining events...")
    await stop_worker()
    logger.info("👋 Log Aggregator stopped")


# ─── FastAPI Application ──────────────────────────────────────────────────────
app = FastAPI(
    title="Pub-Sub Log Aggregator",
    description="""
## Layanan Log Aggregator dengan Idempotent Consumer dan Deduplication

Sistem ini mengimplementasikan pola **Pub-Sub** dengan jaminan:
- **Idempotency**: Event dengan `event_id` yang sama tidak diproses lebih dari satu kali
- **At-least-once delivery**: Publisher dapat mengirim ulang event; aggregator tetap konsisten
- **Crash Tolerance**: Data tersimpan di SQLite, aman saat container restart
- **High Performance**: Mampu memproses 5.000+ event dengan 20% duplikasi

### Catatan Total Ordering
Total ordering **tidak dibutuhkan** dalam konteks aggregator ini.
Aggregator berfungsi sebagai kolektor log; urutan penerimaan tidak mempengaruhi kebenaran.
Jika diperlukan, event dapat diurutkan berdasarkan field `timestamp` saat query.
    """,
    version="1.0.0",
    lifespan=lifespan,
)

# CORS untuk kemudahan development/testing
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─── Health Check ─────────────────────────────────────────────────────────────
@app.get("/health", tags=["System"])
async def health_check():
    """Health check endpoint untuk Docker health probe."""
    return {
        "status": "healthy",
        "service": "log-aggregator",
        "queue_size": get_queue_size(),
    }


# ─── POST /publish ─────────────────────────────────────────────────────────────
@app.post("/publish", response_model=PublishResponse, status_code=202, tags=["Events"])
async def publish_events(
    events: Union[Event, List[Event]]
):
    """
    Publish satu event atau batch event ke aggregator.

    Endpoint ini hanya melakukan validasi skema dan memasukkan event ke queue.
    Proses deduplication dan persistensi dilakukan oleh background worker
    sehingga response selalu cepat (non-blocking).

    - **Single event**: `{ "topic": "...", "event_id": "...", ... }`
    - **Batch events**: `[ { ... }, { ... }, ... ]`

    HTTP 202 Accepted: Event diterima dan di-queue, belum tentu sudah diproses.
    """
    # Normalisasi: bungkus single event menjadi list
    if isinstance(events, Event):
        event_list = [events]
    else:
        event_list = events

    if not event_list:
        raise HTTPException(status_code=400, detail="Minimal harus ada satu event")

    # Masukkan semua event ke queue (sangat cepat — O(1) per event)
    queued_count = 0
    for event in event_list:
        await enqueue_event(event.model_dump())
        queued_count += 1

    logger.info(f"📨 Received {queued_count} event(s) via /publish")

    return PublishResponse(
        status="accepted",
        received=queued_count,
        queued=queued_count,
        message=f"{queued_count} event(s) diterima dan di-queue untuk diproses"
    )


# ─── GET /events ───────────────────────────────────────────────────────────────
@app.get("/events", response_model=List[dict], tags=["Events"])
async def get_events(
    topic: Optional[str] = Query(None, description="Filter berdasarkan nama topik")
):
    """
    Kembalikan daftar event unik yang sudah diproses dan tersimpan di database.

    - Tanpa parameter `topic`: kembalikan semua event dari semua topik
    - Dengan `topic=user.created`: filter hanya event dari topik tersebut

    **Catatan**: Hanya event yang sudah diproses oleh worker yang muncul di sini.
    Event yang masih di queue belum tercantum.
    """
    try:
        events = await get_events_by_topic(topic)
        return events
    except Exception as e:
        logger.error(f"Error fetching events: {e}")
        raise HTTPException(status_code=500, detail=f"Gagal mengambil data event: {str(e)}")


# ─── GET /stats ────────────────────────────────────────────────────────────────
@app.get("/stats", response_model=StatsResponse, tags=["Monitoring"])
async def get_stats():
    """
    Tampilkan statistik runtime aggregator.

    Metrik yang dikembalikan:
    - **received**: Total event masuk ke queue (termasuk duplikat dari publisher)
    - **unique_processed**: Event unik yang berhasil disimpan ke database
    - **duplicate_dropped**: Event duplikat yang dibuang (tidak disimpan)
    - **topics**: Daftar topik yang memiliki event tersimpan
    - **uptime_seconds**: Berapa lama service sudah berjalan
    - **queue_size**: Event yang masih menunggu di in-memory queue
    """
    try:
        topics = await get_all_topics()
        unique_count_db = await get_total_unique_count()

        return StatsResponse(
            received=metrics.received,
            unique_processed=metrics.unique_processed,
            duplicate_dropped=metrics.duplicate_dropped,
            topics=topics,
            uptime_seconds=metrics.uptime_seconds,
            queue_size=get_queue_size(),
        )
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        raise HTTPException(status_code=500, detail=f"Gagal mengambil statistik: {str(e)}")
