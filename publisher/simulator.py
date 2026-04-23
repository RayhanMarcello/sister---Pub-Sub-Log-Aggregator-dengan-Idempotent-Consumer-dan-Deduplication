"""
publisher/simulator.py - Simulasi Publisher dengan At-least-once Delivery

Skrip ini mensimulasikan publisher yang:
1. Menghasilkan 5.000+ event unik
2. Mengirim ulang ~20% event secara acak (mensimulasikan retry / at-least-once delivery)
3. Mengirim dalam batch untuk efisiensi
4. Melaporkan statistik pengiriman

Ini mendemonstrasikan bahwa aggregator benar-benar idempotent:
meskipun publisher mengirim event yang sama berkali-kali, aggregator
hanya menyimpan satu salinan setiap event.

Penggunaan:
    python simulator.py [--url URL] [--events N] [--dup-rate RATE]

Contoh:
    python simulator.py --url http://localhost:8080 --events 5000 --dup-rate 0.2
"""

import asyncio
import aiohttp
import uuid
import json
import time
import random
import argparse
import logging
from datetime import datetime, timezone
from typing import List

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("publisher")

# Daftar topik yang akan digunakan dalam simulasi
TOPICS = [
    "user.registered",
    "user.login",
    "user.logout",
    "order.created",
    "order.paid",
    "order.shipped",
    "payment.success",
    "payment.failed",
    "inventory.updated",
    "notification.sent",
]


def generate_events(count: int) -> List[dict]:
    """Generate sejumlah event unik dengan payload realistis."""
    events = []
    for i in range(count):
        topic = random.choice(TOPICS)
        event = {
            "topic": topic,
            "event_id": f"evt-{uuid.uuid4()}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": random.choice(["api-gateway", "mobile-app", "web-frontend", "batch-job"]),
            "payload": {
                "seq": i,
                "user_id": random.randint(1000, 9999),
                "session_id": str(uuid.uuid4())[:8],
                "metadata": {
                    "version": "1.0",
                    "region": random.choice(["id-jkt", "id-bdg", "id-sby"])
                }
            }
        }
        events.append(event)
    return events


def add_duplicates(events: List[dict], dup_rate: float) -> List[dict]:
    """
    Sisipkan duplikat ke dalam daftar event untuk simulasi at-least-once delivery.

    Args:
        events: Daftar event original
        dup_rate: Persentase duplikat (0.2 = 20%)

    Returns:
        Daftar event dengan duplikat disisipkan secara acak
    """
    dup_count = int(len(events) * dup_rate)
    duplicates = random.choices(events, k=dup_count)

    # Gabungkan dan acak urutan
    all_events = events + duplicates
    random.shuffle(all_events)

    logger.info(
        f"📦 Generated {len(events)} unique events + {dup_count} duplicates "
        f"= {len(all_events)} total events to send"
    )
    return all_events, dup_count


async def send_batch(
    session: aiohttp.ClientSession,
    url: str,
    batch: List[dict],
    batch_num: int
) -> dict:
    """Kirim satu batch event ke aggregator."""
    try:
        async with session.post(
            f"{url}/publish",
            json=batch,
            headers={"Content-Type": "application/json"},
            timeout=aiohttp.ClientTimeout(total=30)
        ) as resp:
            if resp.status == 202:
                data = await resp.json()
                return {"success": True, "queued": data.get("queued", 0)}
            else:
                text = await resp.text()
                logger.error(f"Batch {batch_num} failed: HTTP {resp.status} - {text}")
                return {"success": False, "queued": 0}
    except aiohttp.ClientError as e:
        logger.error(f"Batch {batch_num} connection error: {e}")
        return {"success": False, "queued": 0}


async def run_simulation(
    aggregator_url: str,
    total_events: int = 5000,
    dup_rate: float = 0.20,
    batch_size: int = 100,
    concurrency: int = 10,
):
    """
    Jalankan simulasi pengiriman event secara bulk.

    Args:
        aggregator_url: URL base aggregator (misal http://aggregator:8080)
        total_events: Jumlah event unik yang dibuat
        dup_rate: Rasio duplikat yang disisipkan
        batch_size: Jumlah event per batch HTTP request
        concurrency: Jumlah concurrent HTTP request
    """
    logger.info(f"🚀 Starting simulation → {aggregator_url}")
    logger.info(f"   Events: {total_events} unique | Dup rate: {dup_rate*100:.0f}%")
    logger.info(f"   Batch size: {batch_size} | Concurrency: {concurrency}")

    # Wait for aggregator to be ready
    logger.info("⏳ Waiting for aggregator to be ready...")
    async with aiohttp.ClientSession() as session:
        for attempt in range(30):
            try:
                async with session.get(f"{aggregator_url}/health", timeout=aiohttp.ClientTimeout(total=5)) as r:
                    if r.status == 200:
                        logger.info("✅ Aggregator is ready!")
                        break
            except Exception:
                pass
            await asyncio.sleep(2)
            if attempt % 5 == 4:
                logger.info(f"   Still waiting... ({attempt + 1}/30)")
        else:
            logger.error("❌ Aggregator not reachable after 60 seconds. Exiting.")
            return

    # Generate events dengan duplikat
    unique_events = generate_events(total_events)
    all_events, dup_count = add_duplicates(unique_events, dup_rate)

    # Split menjadi batch
    batches = [
        all_events[i:i + batch_size]
        for i in range(0, len(all_events), batch_size)
    ]
    logger.info(f"📬 Sending {len(all_events)} events in {len(batches)} batches...")

    # Kirim batch secara concurrent dengan semaphore untuk rate limiting
    start_time = time.time()
    semaphore = asyncio.Semaphore(concurrency)
    total_queued = 0
    failed_batches = 0

    async def send_with_semaphore(session, batch, batch_num):
        async with semaphore:
            return await send_batch(session, aggregator_url, batch, batch_num)

    async with aiohttp.ClientSession() as session:
        tasks = [
            send_with_semaphore(session, batch, i + 1)
            for i, batch in enumerate(batches)
        ]

        results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in results:
            if isinstance(result, Exception):
                failed_batches += 1
            elif result.get("success"):
                total_queued += result.get("queued", 0)
            else:
                failed_batches += 1

    elapsed = time.time() - start_time
    throughput = len(all_events) / elapsed if elapsed > 0 else 0

    # ─── Laporan Akhir ────────────────────────────────────────────────────
    logger.info("\n" + "="*60)
    logger.info("📊 SIMULATION REPORT")
    logger.info("="*60)
    logger.info(f"   Total events sent  : {len(all_events):,}")
    logger.info(f"   Unique events      : {total_events:,}")
    logger.info(f"   Duplicate injected : {dup_count:,} ({dup_rate*100:.0f}%)")
    logger.info(f"   Successfully queued: {total_queued:,}")
    logger.info(f"   Failed batches     : {failed_batches}")
    logger.info(f"   Time elapsed       : {elapsed:.2f}s")
    logger.info(f"   Throughput         : {throughput:,.0f} events/sec")
    logger.info("="*60)
    logger.info("⏳ Waiting 3s for worker to finish processing...")
    await asyncio.sleep(3)

    # Cek statistik dari aggregator
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(f"{aggregator_url}/stats") as resp:
                if resp.status == 200:
                    stats = await resp.json()
                    logger.info("\n📈 AGGREGATOR STATS:")
                    logger.info(f"   Received (total)   : {stats.get('received', 'N/A'):,}")
                    logger.info(f"   Unique processed   : {stats.get('unique_processed', 'N/A'):,}")
                    logger.info(f"   Duplicate dropped  : {stats.get('duplicate_dropped', 'N/A'):,}")
                    logger.info(f"   Topics             : {stats.get('topics', [])}")
                    logger.info(f"   Uptime             : {stats.get('uptime_seconds', 0):.1f}s")
                    logger.info(f"   Queue size         : {stats.get('queue_size', 0)}")

                    # Validasi hasil
                    recv = stats.get('received', 0)
                    uniq = stats.get('unique_processed', 0)
                    dup  = stats.get('duplicate_dropped', 0)
                    if recv == uniq + dup:
                        logger.info("\n✅ VALIDATION PASSED: received == unique + dropped")
                    else:
                        logger.warning(f"\n⚠️  VALIDATION WARNING: {recv} != {uniq} + {dup} (may still be processing)")
        except Exception as e:
            logger.error(f"Failed to get stats: {e}")

    logger.info("\n✅ Simulation complete!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Log Aggregator Publisher Simulator")
    parser.add_argument(
        "--url",
        default=os.getenv("AGGREGATOR_URL", "http://localhost:8080"),
        help="URL aggregator service (default: http://localhost:8080)"
    )
    parser.add_argument(
        "--events",
        type=int,
        default=5000,
        help="Jumlah event unik yang dikirim (default: 5000)"
    )
    parser.add_argument(
        "--dup-rate",
        type=float,
        default=0.20,
        help="Rasio duplikat yang disisipkan 0.0-1.0 (default: 0.20)"
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Jumlah event per batch request (default: 100)"
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=10,
        help="Jumlah concurrent request (default: 10)"
    )

    import os
    args = parser.parse_args()

    asyncio.run(run_simulation(
        aggregator_url=args.url,
        total_events=args.events,
        dup_rate=args.dup_rate,
        batch_size=args.batch_size,
        concurrency=args.concurrency,
    ))
