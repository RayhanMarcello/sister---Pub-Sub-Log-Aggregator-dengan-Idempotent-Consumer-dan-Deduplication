"""
database.py - Lapisan persistensi menggunakan SQLite + aiosqlite

Alasan pemilihan SQLite:
- Ringan, tidak butuh server terpisah, cocok untuk single-node aggregator
- aiosqlite memungkinkan operasi I/O database secara async (non-blocking)
- Data tersimpan di file, sehingga crash-tolerant (data tidak hilang saat restart)

Strategi Deduplication Store:
- Tabel `processed_events` menyimpan setiap event unik berdasarkan (topic, event_id)
- Index komposit pada (topic, event_id) untuk query dedup yang sangat cepat
- Constraint UNIQUE pada (topic, event_id) sebagai guard level database

Catatan Total Ordering:
- Total ordering TIDAK dibutuhkan dalam konteks aggregator ini.
  Aggregator berfungsi sebagai kolektor log/event; urutan penerimaan tidak mempengaruhi
  kebenaran data. Yang penting adalah setiap event unik tersimpan tepat sekali (exactly-once
  semantics dari sisi storage). Jika ordering diperlukan (misal replay event), cukup
  sort berdasarkan kolom `timestamp` saat query.
"""

import aiosqlite
import json
import logging
from datetime import datetime, timezone
from typing import Optional, List
from pathlib import Path

logger = logging.getLogger(__name__)

# Path database — dikonfigurasi via env variable untuk kemudahan Docker volume mounting
import os
DB_PATH = os.getenv("DB_PATH", "/app/data/events.db")


async def init_db() -> None:
    """
    Inisialisasi database: buat tabel dan index jika belum ada.
    Dipanggil sekali saat aplikasi startup.
    """
    # Pastikan direktori data ada
    db_dir = Path(DB_PATH).parent
    db_dir.mkdir(parents=True, exist_ok=True)

    async with aiosqlite.connect(DB_PATH) as db:
        # Aktifkan WAL mode untuk performa write lebih baik dan mengurangi lock contention
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA synchronous=NORMAL;")
        await db.execute("PRAGMA cache_size=10000;")

        # Tabel utama untuk menyimpan event yang sudah diproses
        await db.execute("""
            CREATE TABLE IF NOT EXISTS processed_events (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                topic        TEXT    NOT NULL,
                event_id     TEXT    NOT NULL,
                timestamp    TEXT    NOT NULL,
                source       TEXT    NOT NULL,
                payload      TEXT    NOT NULL DEFAULT '{}',
                processed_at TEXT    NOT NULL,
                UNIQUE(topic, event_id)   -- Guard level DB untuk deduplication
            )
        """)

        # Index komposit untuk mempercepat pengecekan duplikasi (SELECT pada dedup)
        # Tanpa index, setiap pengecekan akan full table scan = O(n)
        # Dengan index btree, kompleksitas menjadi O(log n) — krusial untuk 5000+ events
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_topic_event_id
            ON processed_events(topic, event_id)
        """)

        # Index tambahan pada topic saja untuk query GET /events?topic=...
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_topic
            ON processed_events(topic)
        """)

        await db.commit()

    logger.info(f"Database initialized at {DB_PATH}")


async def is_duplicate(topic: str, event_id: str) -> bool:
    """
    Cek apakah kombinasi (topic, event_id) sudah ada di database.

    Returns:
        True  jika event sudah pernah diproses (DUPLIKAT → harus di-drop)
        False jika event baru (UNIK → harus diproses)
    """
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT 1 FROM processed_events WHERE topic = ? AND event_id = ? LIMIT 1",
            (topic, event_id)
        ) as cursor:
            row = await cursor.fetchone()
            return row is not None


async def save_event(event_data: dict) -> bool:
    """
    Simpan event ke database secara atomik.

    Menggunakan INSERT OR IGNORE agar thread-safe dan idempotent:
    - Jika (topic, event_id) sudah ada → IGNORE (tidak error, tidak duplikat)
    - Jika belum ada → INSERT baru

    Returns:
        True  jika event berhasil disimpan (baru)
        False jika event diabaikan (duplikat sudah ada)
    """
    processed_at = datetime.now(timezone.utc).isoformat()

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        cursor = await db.execute(
            """
            INSERT OR IGNORE INTO processed_events
                (topic, event_id, timestamp, source, payload, processed_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                event_data["topic"],
                event_data["event_id"],
                event_data["timestamp"],
                event_data["source"],
                json.dumps(event_data.get("payload", {})),
                processed_at,
            )
        )
        await db.commit()

        # rowcount = 1 berarti INSERT berhasil; = 0 berarti IGNORED (duplikat)
        return cursor.rowcount == 1


async def get_events_by_topic(topic: Optional[str] = None) -> List[dict]:
    """
    Ambil semua event dari DB, dengan filter topic opsional.

    Args:
        topic: Jika None, kembalikan semua event dari semua topik.

    Returns:
        List of event dicts yang sudah diproses dan tersimpan di DB.
    """
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row  # Akses kolom by name

        if topic:
            async with db.execute(
                """
                SELECT id, topic, event_id, timestamp, source, payload, processed_at
                FROM processed_events
                WHERE topic = ?
                ORDER BY processed_at DESC
                """,
                (topic,)
            ) as cursor:
                rows = await cursor.fetchall()
        else:
            async with db.execute(
                """
                SELECT id, topic, event_id, timestamp, source, payload, processed_at
                FROM processed_events
                ORDER BY processed_at DESC
                """
            ) as cursor:
                rows = await cursor.fetchall()

        result = []
        for row in rows:
            result.append({
                "id": row["id"],
                "topic": row["topic"],
                "event_id": row["event_id"],
                "timestamp": row["timestamp"],
                "source": row["source"],
                "payload": json.loads(row["payload"]),
                "processed_at": row["processed_at"],
            })
        return result


async def get_all_topics() -> List[str]:
    """Ambil daftar topik unik yang tersimpan di database."""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT DISTINCT topic FROM processed_events ORDER BY topic"
        ) as cursor:
            rows = await cursor.fetchall()
            return [row[0] for row in rows]


async def get_total_unique_count() -> int:
    """Hitung total event unik yang tersimpan."""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT COUNT(*) FROM processed_events"
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0
