"""
models.py - Definisi skema data menggunakan Pydantic

Modul ini mendefinisikan struktur data Event yang digunakan di seluruh sistem.
Pydantic digunakan untuk validasi otomatis saat data diterima dari API.
"""

from pydantic import BaseModel, Field, field_validator
from typing import Any, Optional, List
from datetime import datetime, timezone


class Event(BaseModel):
    """
    Skema minimal untuk sebuah Event dalam sistem Pub-Sub Log Aggregator.

    Atribut:
        topic     : Nama topik/channel tempat event dipublikasikan (e.g., "user.created")
        event_id  : Identifier unik event dari sisi publisher — digunakan untuk dedup
        timestamp : Waktu event dibuat dalam format ISO 8601 (UTC)
        source    : Nama layanan/aplikasi yang menerbitkan event
        payload   : Data bebas berformat dict yang dibawa event
    """
    topic: str = Field(..., min_length=1, description="Nama topik event")
    event_id: str = Field(..., min_length=1, description="ID unik event (UUID disarankan)")
    timestamp: str = Field(..., description="Waktu event dalam format ISO8601")
    source: str = Field(..., min_length=1, description="Sumber/publisher event")
    payload: dict[str, Any] = Field(default_factory=dict, description="Data payload bebas")

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        """Validasi format timestamp harus ISO 8601 yang valid."""
        try:
            # Coba parse standard ISO format
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            raise ValueError(
                f"timestamp '{v}' bukan format ISO8601 yang valid. "
                "Gunakan format seperti: 2024-01-15T10:30:00Z atau 2024-01-15T10:30:00+07:00"
            )
        return v

    @field_validator("topic")
    @classmethod
    def validate_topic(cls, v: str) -> str:
        """Topic tidak boleh hanya berisi spasi."""
        if not v.strip():
            raise ValueError("topic tidak boleh kosong atau hanya spasi")
        return v.strip()

    @field_validator("event_id")
    @classmethod
    def validate_event_id(cls, v: str) -> str:
        """Event ID tidak boleh hanya berisi spasi."""
        if not v.strip():
            raise ValueError("event_id tidak boleh kosong atau hanya spasi")
        return v.strip()

    model_config = {
        "json_schema_extra": {
            "example": {
                "topic": "user.registered",
                "event_id": "evt-7f3a1b2c-4d5e-6f7a-8b9c-0d1e2f3a4b5c",
                "timestamp": "2024-01-15T10:30:00Z",
                "source": "auth-service",
                "payload": {
                    "user_id": 42,
                    "email": "user@example.com",
                    "plan": "premium"
                }
            }
        }
    }


class PublishResponse(BaseModel):
    """Response dari endpoint POST /publish."""
    status: str
    received: int
    queued: int
    message: str


class EventRecord(BaseModel):
    """Representasi event yang tersimpan di database, dengan metadata tambahan."""
    id: int
    topic: str
    event_id: str
    timestamp: str
    source: str
    payload: dict[str, Any]
    processed_at: str  # Waktu event diproses oleh worker (bukan waktu dari publisher)


class StatsResponse(BaseModel):
    """Response dari endpoint GET /stats."""
    received: int           # Total event masuk ke queue (termasuk duplikat)
    unique_processed: int   # Event unik yang berhasil disimpan ke DB
    duplicate_dropped: int  # Event duplikat yang dibuang
    topics: List[str]       # Daftar topik yang ada
    uptime_seconds: float   # Waktu berjalan server dalam detik
    queue_size: int         # Jumlah event yang masih menunggu di queue
