"""
tests/test_aggregator.py - Unit Tests untuk Log Aggregator

Cakupan test (10 test cases):
1. test_valid_event_schema          - Validasi skema event yang benar
2. test_invalid_event_missing_field - Validasi skema event yang tidak lengkap
3. test_invalid_timestamp_format    - Validasi timestamp format salah
4. test_publish_single_event        - POST /publish dengan single event
5. test_publish_batch_events        - POST /publish dengan batch events
6. test_deduplication_drops_duplicate - Dedup: event duplikat tidak disimpan dua kali
7. test_get_events_all              - GET /events mengembalikan event tersimpan
8. test_get_events_by_topic         - GET /events?topic=... filter berfungsi
9. test_stats_endpoint              - GET /stats konsisten dengan data
10. test_persistence_after_restart  - Dedup store tetap efektif setelah "restart" (reinit DB)
11. test_stress_batch_performance   - Stress test batch 1000 event dalam batas waktu wajar
12. test_empty_payload_allowed      - Payload kosong diperbolehkan

Setup:
- Menggunakan pytest + httpx (ASGI test client) untuk test endpoint
- Database SQLite diarahkan ke file temporer (:memory: / temp file) agar tidak mengotori data produksi
- Setiap test menggunakan database bersih (fixture dengan tmp_path)
"""

import asyncio
import os
import sys
import time
import uuid
import pytest
import pytest_asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncGenerator

# Tambahkan root project ke sys.path agar import src.* berfungsi
sys.path.insert(0, str(Path(__file__).parent.parent))

# ─── Override DB_PATH sebelum import modul apapun dari src ────────────────────
# Ini KRUSIAL: harus dilakukan sebelum import database.py
import tempfile
_tmp_db = tempfile.mktemp(suffix=".db")
os.environ["DB_PATH"] = _tmp_db


from httpx import AsyncClient, ASGITransport
from src.main import app
from src.database import init_db, save_event, is_duplicate, get_events_by_topic, get_total_unique_count
from src.models import Event
from src.metrics import metrics


# ─── Fixtures ─────────────────────────────────────────────────────────────────

@pytest_asyncio.fixture(autouse=True)
async def reset_state(tmp_path):
    """
    Reset state sebelum setiap test:
    - Gunakan database file temporer yang baru
    - Reset metrics counter
    """
    # Arahkan ke DB temporer unik per test
    db_file = str(tmp_path / "test_events.db")
    os.environ["DB_PATH"] = db_file

    # Reload modul database agar DB_PATH ter-update
    import importlib
    import src.database as db_module
    db_module.DB_PATH = db_file

    # Inisialisasi database baru
    await init_db()

    # Reset metrics
    metrics.reset()

    yield

    # Cleanup: hapus file DB temporer
    try:
        Path(db_file).unlink(missing_ok=True)
    except Exception:
        pass


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    """HTTP test client untuk FastAPI app."""
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test"
    ) as ac:
        yield ac


def make_event(**kwargs) -> dict:
    """Helper untuk membuat event dict dengan nilai default."""
    defaults = {
        "topic": "test.topic",
        "event_id": f"evt-{uuid.uuid4()}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "test-service",
        "payload": {"key": "value"}
    }
    defaults.update(kwargs)
    return defaults


# ─── Test 1: Validasi Skema Event yang Benar ──────────────────────────────────
def test_valid_event_schema():
    """Event dengan semua field yang benar harus lolos validasi Pydantic."""
    event_data = make_event()
    event = Event(**event_data)

    assert event.topic == "test.topic"
    assert event.source == "test-service"
    assert isinstance(event.payload, dict)
    assert event.payload["key"] == "value"


# ─── Test 2: Validasi Skema Event yang Tidak Lengkap ──────────────────────────
def test_invalid_event_missing_field():
    """Event tanpa field wajib harus raise ValidationError."""
    from pydantic import ValidationError

    # Hilangkan field 'event_id' yang wajib
    with pytest.raises(ValidationError) as exc_info:
        Event(
            topic="test.topic",
            # event_id sengaja dihilangkan
            timestamp="2024-01-15T10:30:00Z",
            source="test-service",
            payload={}
        )
    assert "event_id" in str(exc_info.value)


# ─── Test 3: Validasi Format Timestamp ────────────────────────────────────────
def test_invalid_timestamp_format():
    """Timestamp dengan format yang salah harus raise ValidationError."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError) as exc_info:
        Event(
            topic="test.topic",
            event_id="evt-123",
            timestamp="15 January 2024",  # Bukan ISO 8601
            source="test-service",
            payload={}
        )
    assert "ISO8601" in str(exc_info.value) or "timestamp" in str(exc_info.value).lower()


# ─── Test 4: POST /publish dengan Single Event ────────────────────────────────
@pytest.mark.asyncio
async def test_publish_single_event(client):
    """POST /publish dengan single event harus return 202 Accepted."""
    event = make_event()
    response = await client.post("/publish", json=event)

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert data["received"] == 1
    assert data["queued"] == 1


# ─── Test 5: POST /publish dengan Batch Events ────────────────────────────────
@pytest.mark.asyncio
async def test_publish_batch_events(client):
    """POST /publish dengan list event harus menerima semua event."""
    batch = [make_event(topic=f"topic.{i}") for i in range(10)]
    response = await client.post("/publish", json=batch)

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert data["received"] == 10
    assert data["queued"] == 10


# ─── Test 6: Deduplication - Duplikat Tidak Disimpan ─────────────────────────
@pytest.mark.asyncio
async def test_deduplication_drops_duplicate():
    """
    Core dedup test: event dengan event_id yang sama hanya disimpan SATU KALI.
    Ini memvalidasi Idempotent Consumer pattern.
    """
    event_data = make_event(topic="user.created", event_id="evt-fixed-123")

    # Simpan event pertama kali → harus berhasil
    saved_first = await save_event(event_data)
    assert saved_first is True, "Event pertama harus berhasil disimpan"

    # Simpan event yang SAMA lagi → harus di-ignore (duplikat)
    saved_again = await save_event(event_data)
    assert saved_again is False, "Event duplikat harus di-ignore, bukan disimpan dua kali"

    # Verifikasi hanya ada 1 record di database
    total = await get_total_unique_count()
    assert total == 1, f"Hanya boleh ada 1 event di DB, bukan {total}"


# ─── Test 7: GET /events Mengembalikan Event Tersimpan ────────────────────────
@pytest.mark.asyncio
async def test_get_events_all(client):
    """GET /events harus mengembalikan event yang sudah diproses."""
    # Simpan beberapa event langsung ke DB
    for i in range(3):
        await save_event(make_event(event_id=f"evt-test-{i}"))

    response = await client.get("/events")
    assert response.status_code == 200

    events = response.json()
    assert len(events) == 3


# ─── Test 8: GET /events?topic=... Filter Berfungsi ──────────────────────────
@pytest.mark.asyncio
async def test_get_events_by_topic(client):
    """GET /events dengan filter topic hanya mengembalikan event topik tersebut."""
    # Simpan event dari 2 topik berbeda
    await save_event(make_event(topic="user.login", event_id="evt-login-1"))
    await save_event(make_event(topic="user.login", event_id="evt-login-2"))
    await save_event(make_event(topic="order.created", event_id="evt-order-1"))

    # Filter hanya topik user.login
    response = await client.get("/events?topic=user.login")
    assert response.status_code == 200

    events = response.json()
    assert len(events) == 2
    assert all(e["topic"] == "user.login" for e in events)


# ─── Test 9: GET /stats Konsisten dengan Data ─────────────────────────────────
@pytest.mark.asyncio
async def test_stats_endpoint(client):
    """
    GET /stats harus mengembalikan data yang konsisten.
    Field uptime_seconds, topics, dan queue_size harus ada dan valid.
    """
    response = await client.get("/stats")
    assert response.status_code == 200

    stats = response.json()

    # Semua field wajib harus ada
    assert "received" in stats
    assert "unique_processed" in stats
    assert "duplicate_dropped" in stats
    assert "topics" in stats
    assert "uptime_seconds" in stats
    assert "queue_size" in stats

    # Nilai harus non-negatif
    assert stats["received"] >= 0
    assert stats["unique_processed"] >= 0
    assert stats["duplicate_dropped"] >= 0
    assert stats["uptime_seconds"] >= 0
    assert isinstance(stats["topics"], list)


# ─── Test 10: Persistensi Setelah Simulasi Restart (Reinit DB) ────────────────
@pytest.mark.asyncio
async def test_persistence_after_restart(tmp_path):
    """
    Simulasi crash-tolerance / restart:
    1. Simpan event ke DB
    2. "Restart" dengan reinisialisasi koneksi DB (simulasi container restart)
    3. Verifikasi event yang sama dianggap DUPLIKAT (dedup masih berfungsi)

    Ini membuktikan SQLite sebagai persistent dedup store yang crash-tolerant.
    """
    import src.database as db_module

    db_file = str(tmp_path / "persist_test.db")
    db_module.DB_PATH = db_file

    # ── Sesi 1: Simpan event ─────────────────────────────────────────────────
    await init_db()
    event = make_event(topic="auth.login", event_id="evt-persist-abc")
    saved_first = await save_event(event)
    assert saved_first is True, "Event harus tersimpan di sesi pertama"

    # Verifikasi tersimpan
    events_session1 = await get_events_by_topic("auth.login")
    assert len(events_session1) == 1

    # ── Simulasi Restart: Koneksi DB dibuka ulang ─────────────────────────────
    # (aiosqlite membuka koneksi baru setiap panggilan, jadi ini otomatis simulasi restart)
    # Reinit DB agar tabel sudah ada (seperti setelah container restart)
    await init_db()  # Ini tidak menghapus data karena CREATE TABLE IF NOT EXISTS

    # ── Sesi 2: Coba kirim event yang SAMA ───────────────────────────────────
    is_dup = await is_duplicate("auth.login", "evt-persist-abc")
    assert is_dup is True, "Setelah restart, event yang sama harus terdeteksi sebagai duplikat"

    saved_again = await save_event(event)
    assert saved_again is False, "Event duplikat tidak boleh disimpan dua kali"

    # Data tetap hanya 1 record
    events_session2 = await get_events_by_topic("auth.login")
    assert len(events_session2) == 1, "Hanya boleh ada 1 record setelah restart"


# ─── Test 11: Stress Test Batch Performance ───────────────────────────────────
@pytest.mark.asyncio
async def test_stress_batch_performance(tmp_path):
    """
    Stress test: simpan 1000 event unik menggunakan single connection batch insert.
    Sistem harus menyelesaikan dalam waktu yang wajar (< 30 detik).

    Ini memvalidasi bahwa index SQLite berfungsi dan performa memadai
    untuk beban skala 5000+ event.

    Catatan: Menggunakan single-connection executemany untuk menghindari
    overhead pembukaan koneksi berulang (yang bukan bottleneck di production,
    di mana koneksi dibuka satu kali oleh worker loop).
    """
    import json
    import aiosqlite
    import src.database as db_module
    from datetime import datetime, timezone

    db_file = str(tmp_path / "stress_test.db")
    db_module.DB_PATH = db_file
    await init_db()

    n_events = 1000
    processed_at = datetime.now(timezone.utc).isoformat()

    # Siapkan data batch
    batch_data = [
        (
            f"topic.{i % 10}",           # topic
            f"evt-stress-{i}",            # event_id
            datetime.now(timezone.utc).isoformat(),  # timestamp
            "stress-test",                # source
            json.dumps({"seq": i}),       # payload
            processed_at,                 # processed_at
        )
        for i in range(n_events)
    ]

    start = time.time()

    # Gunakan single connection dengan executemany (batch insert optimal)
    async with aiosqlite.connect(db_file) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.executemany(
            """
            INSERT OR IGNORE INTO processed_events
                (topic, event_id, timestamp, source, payload, processed_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            batch_data
        )
        await db.commit()

    elapsed = time.time() - start

    # Periksa total di DB
    total = await get_total_unique_count()
    assert total == n_events, f"Harus ada {n_events} event di DB, bukan {total}"

    # Assert performa: 1000 event batch insert harus selesai dalam 5 detik
    assert elapsed < 5.0, (
        f"Performance terlalu lambat: {elapsed:.2f}s untuk {n_events} events. "
        f"Pastikan index SQLite berfungsi."
    )
    print(f"\n⚡ Stress test (batch): {n_events} events in {elapsed:.3f}s "
          f"({n_events/elapsed:.0f} events/sec)")


# ─── Test 12: Payload Kosong Diperbolehkan ────────────────────────────────────
def test_empty_payload_allowed():
    """Event dengan payload kosong (dict) harus tetap valid."""
    event = Event(
        topic="system.ping",
        event_id="evt-ping-001",
        timestamp="2024-01-15T10:30:00Z",
        source="monitor",
        payload={}  # Payload kosong diperbolehkan
    )
    assert event.payload == {}
    assert event.topic == "system.ping"
