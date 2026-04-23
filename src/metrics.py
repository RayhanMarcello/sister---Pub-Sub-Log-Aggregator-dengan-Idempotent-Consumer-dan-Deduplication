"""
metrics.py - Thread-safe in-memory metrics counter

Menggunakan class singleton untuk menyimpan statistik runtime:
- received: total event yang masuk ke queue (termasuk duplikat)
- unique_processed: event unik yang berhasil disimpan
- duplicate_dropped: event duplikat yang dibuang
- start_time: waktu server pertama kali start (untuk hitung uptime)

Catatan: counter dalam asyncio single-process environment bersifat thread-safe
karena GIL Python menjamin atomic increment pada integer.
"""

import time
from dataclasses import dataclass, field


@dataclass
class Metrics:
    """Container untuk seluruh metrik runtime aplikasi."""
    _received: int = 0
    _unique_processed: int = 0
    _duplicate_dropped: int = 0
    _start_time: float = field(default_factory=time.time)

    def increment_received(self) -> None:
        self._received += 1

    def increment_unique_processed(self) -> None:
        self._unique_processed += 1

    def increment_duplicate_dropped(self) -> None:
        self._duplicate_dropped += 1

    @property
    def received(self) -> int:
        return self._received

    @property
    def unique_processed(self) -> int:
        return self._unique_processed

    @property
    def duplicate_dropped(self) -> int:
        return self._duplicate_dropped

    @property
    def uptime_seconds(self) -> float:
        return round(time.time() - self._start_time, 2)

    def reset(self) -> None:
        """Reset semua counter — berguna untuk testing."""
        self._received = 0
        self._unique_processed = 0
        self._duplicate_dropped = 0
        self._start_time = time.time()


# Singleton instance — diimport dari modul lain
metrics = Metrics()
