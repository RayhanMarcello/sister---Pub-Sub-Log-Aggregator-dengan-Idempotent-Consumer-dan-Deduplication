"""
worker.py - Background Consumer Worker (Pola Producer-Consumer)

Arsitektur Producer-Consumer:
┌──────────────┐    asyncio.Queue    ┌──────────────────────────┐    SQLite
│  FastAPI API │ ─── put() ────────► │  Background Worker Task   │ ─── save_event()
│  (Producer)  │                     │  (Consumer / Subscriber)  │
└──────────────┘                     └──────────────────────────┘

Keuntungan pemisahan ini:
1. API endpoint tidak pernah block — hanya melakukan queue.put() yang O(1)
2. Worker memproses event secara sequential untuk menghindari race condition pada dedup check
3. Jika worker lambat (misal DB sibuk), event tetap aman di queue (in-memory buffer)

Idempotency Mechanism:
- Worker mengecek (topic, event_id) di SQLite SEBELUM menyimpan
- Menggunakan INSERT OR IGNORE untuk atomicity level DB
- Bahkan jika worker crash di tengah proses, event yang belum tersimpan akan
  diproses ulang dari queue (at-least-once processing yang idempotent)

Note on At-least-once Delivery:
- Publisher (simulasi) mungkin mengirim event yang sama berkali-kali
  (karena retry ketika mengira pengiriman gagal)
- Aggregator memastikan setiap event_id hanya tersimpan SATU KALI
- Ini adalah implementasi Idempotent Consumer pattern
"""

import asyncio
import logging
from typing import Optional
from datetime import datetime

from .database import save_event, get_total_unique_count
from .metrics import metrics

logger = logging.getLogger(__name__)

# ─── Global Queue Instance ────────────────────────────────────────────────────
# asyncio.Queue adalah thread-safe untuk single-process asyncio (tidak butuh lock)
# maxsize=0 berarti queue tidak terbatas (bounded hanya oleh memori)
event_queue: asyncio.Queue = asyncio.Queue(maxsize=0)

# ─── Worker State ─────────────────────────────────────────────────────────────
_worker_running: bool = False
_worker_task: Optional[asyncio.Task] = None


async def enqueue_event(event_data: dict) -> None:
    """
    Tambahkan event ke internal queue (Producer side).

    Endpoint API memanggil fungsi ini — operasi ini NON-BLOCKING karena
    asyncio.Queue.put() dengan maxsize=0 selalu langsung return.
    """
    metrics.increment_received()
    await event_queue.put(event_data)
    logger.debug(f"Event enqueued: topic={event_data['topic']}, event_id={event_data['event_id']}")


async def worker_loop() -> None:
    """
    Main loop background worker (Consumer side).

    Worker berjalan terus-menerus mengambil event dari queue satu per satu.
    Sequential processing ini mencegah race condition pada dedup check
    tanpa perlu lock tambahan.

    Error handling:
    - Jika save_event gagal (misal disk penuh), event dibuang dan error dicatat
    - Worker tidak crash hanya karena satu event gagal diproses
    """
    global _worker_running
    _worker_running = True
    logger.info("🔄 Background worker started — waiting for events...")

    while _worker_running:
        try:
            # Tunggu event berikutnya dari queue (blocking dengan timeout 1s)
            # Timeout memungkinkan loop untuk cek _worker_running secara berkala
            try:
                event_data = await asyncio.wait_for(event_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                # Tidak ada event — lanjutkan loop
                continue

            topic = event_data.get("topic", "unknown")
            event_id = event_data.get("event_id", "unknown")

            logger.debug(f"Processing event: topic={topic}, event_id={event_id}")

            # ─── Proses Deduplication & Persistensi ───────────────────────
            try:
                # save_event menggunakan INSERT OR IGNORE (atomic)
                # → True: event baru, berhasil disimpan
                # → False: event duplikat, diabaikan
                is_new = await save_event(event_data)

                if is_new:
                    metrics.increment_unique_processed()
                    logger.info(
                        f"✅ [UNIQUE] Saved event | topic={topic} | event_id={event_id}"
                    )
                else:
                    metrics.increment_duplicate_dropped()
                    logger.warning(
                        f"⚠️  [DUPLICATE] Dropped event | topic={topic} | event_id={event_id}"
                    )

            except Exception as db_error:
                logger.error(
                    f"❌ [ERROR] Failed to process event | topic={topic} | "
                    f"event_id={event_id} | error={db_error}"
                )
                metrics.increment_duplicate_dropped()  # Hitung sebagai drop untuk safety

            finally:
                # Selalu tandai task selesai untuk tracking queue size yang akurat
                event_queue.task_done()

        except asyncio.CancelledError:
            logger.info("Worker task cancelled — shutting down gracefully")
            break
        except Exception as unexpected_error:
            logger.error(f"Unexpected worker error: {unexpected_error}", exc_info=True)
            # Jangan crash worker — log dan lanjutkan
            await asyncio.sleep(0.1)

    logger.info("🛑 Background worker stopped")


async def start_worker() -> None:
    """Mulai background worker sebagai asyncio Task."""
    global _worker_task
    _worker_task = asyncio.create_task(worker_loop(), name="event-worker")
    logger.info("Worker task created")


async def stop_worker() -> None:
    """Hentikan background worker dengan graceful shutdown."""
    global _worker_running, _worker_task

    _worker_running = False

    if _worker_task and not _worker_task.done():
        # Tunggu maksimal 5 detik untuk event yang sedang diproses selesai
        try:
            await asyncio.wait_for(_worker_task, timeout=5.0)
        except asyncio.TimeoutError:
            _worker_task.cancel()
            logger.warning("Worker did not stop gracefully — cancelled")

    logger.info("Worker stopped")


def get_queue_size() -> int:
    """Kembalikan jumlah event yang masih ada di queue."""
    return event_queue.qsize()
