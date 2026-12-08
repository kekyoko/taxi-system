"""Slow external payment gateway simulator with idempotent provider keys."""

from __future__ import annotations

import hashlib
import json
import os
import random
import time

from fastapi import FastAPI, Query
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from psycopg.types.json import Jsonb

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.db import connection, transaction  # noqa: E402
from app.errors import validation_handler  # noqa: E402

app = FastAPI(title="C14 payment gateway simulator", version="1.0.0")
app.add_exception_handler(RequestValidationError, validation_handler)

MIN_DELAY_MS = int(os.environ.get("SIM_MIN_DELAY_MS", "2000"))
MAX_DELAY_MS = int(os.environ.get("SIM_MAX_DELAY_MS", "8000"))
FAIL_RATE = float(os.environ.get("SIM_FAIL_RATE", "0.10"))
DECLINE_RATE = float(os.environ.get("SIM_DECLINE_RATE", "0.10"))
SEED = os.environ.get("SIM_SEED", "taxi-seed")
TRANSIENT_RANDOM = random.Random(f"{SEED}:transient")
UNAVAILABLE_UNTIL = time.monotonic() + int(os.environ.get("SIM_UNAVAILABLE_SECONDS", "0"))


class Charge(BaseModel):
    key: str = Field(min_length=1, max_length=128)
    amount_minor: int = Field(ge=1)
    currency: str = Field(default="UAH", min_length=3, max_length=3)


def _rng(key: str) -> random.Random:
    digest = hashlib.sha256(f"{SEED}:{key}".encode()).hexdigest()
    return random.Random(int(digest[:16], 16))


@app.get("/health")
def health():
    return {"status": "ok", "service": "external-sim"}


@app.post("/charge")
def charge(body: Charge):
    with connection() as conn:
        saved = conn.execute(
            "SELECT status, response FROM sim.provider_effects WHERE provider_key=%s",
            (body.key,),
        ).fetchone()
    if saved:
        status_code = 200 if saved["status"] == "succeeded" else 422
        return JSONResponse(
            status_code=status_code, content=saved["response"],
            media_type="application/json" if status_code == 200 else "application/problem+json",
        )

    if time.monotonic() < UNAVAILABLE_UNTIL:
        # 503 is never remembered for a key: a later retry can succeed.
        return JSONResponse(
            status_code=503,
            content={
                "type": "https://example.edu/taxi/problems/provider_unavailable",
                "title": "Service Unavailable", "status": 503,
                "detail": "Payment gateway temporarily unavailable",
            },
            headers={"Retry-After": "2"},
            media_type="application/problem+json",
        )

    rng = _rng(body.key)
    delay = rng.uniform(MIN_DELAY_MS, MAX_DELAY_MS) / 1000
    time.sleep(delay)
    if TRANSIENT_RANDOM.random() < FAIL_RATE:
        # Transient failures are sampled per attempt; the business outcome is seeded per key.
        return JSONResponse(
            status_code=503,
            content={
                "type": "https://example.edu/taxi/problems/provider_unavailable",
                "title": "Service Unavailable", "status": 503,
                "detail": "Payment gateway temporarily unavailable",
            },
            headers={"Retry-After": "2"},
            media_type="application/problem+json",
        )
    if rng.random() < DECLINE_RATE:
        status = "declined"
        response = {
            "type": "https://example.edu/taxi/problems/provider_declined",
            "title": "Payment declined", "status": 422,
            "detail": "Card was declined by the provider", "reason": "card_declined",
        }
    else:
        status = "succeeded"
        response = {
            "status": "succeeded",
            "charge_id": hashlib.sha256(body.key.encode()).hexdigest()[:16],
            "amount_minor": body.amount_minor,
            "currency": body.currency,
        }
    with transaction() as conn:
        saved = conn.execute(
            """
            INSERT INTO sim.provider_effects(provider_key, status, response)
            VALUES (%s, %s, %s)
            ON CONFLICT (provider_key) DO NOTHING
            RETURNING status, response
            """,
            (body.key, status, Jsonb(response)),
        ).fetchone()
        if saved is None:
            saved = conn.execute(
                "SELECT status, response FROM sim.provider_effects WHERE provider_key=%s",
                (body.key,),
            ).fetchone()
    succeeded = saved["status"] == "succeeded"
    return JSONResponse(
        status_code=200 if succeeded else 422, content=saved["response"],
        media_type="application/json" if succeeded else "application/problem+json",
    )


@app.get("/position/{ride_id}")
def position(ride_id: str, tick: int, lat: float, lon: float):
    """Generate a repeatable sample without a map or real vehicle data."""
    offset = _rng(f"position:{ride_id}:{tick}")
    return {"lat": round(lat + offset.uniform(-0.002, 0.002), 6),
            "lon": round(lon + offset.uniform(-0.002, 0.002), 6)}

@app.get("/effects")
def effects(key: str | None = None):
    with connection() as conn:
        rows = conn.execute(
            """
            SELECT provider_key, status, response, created_at
            FROM sim.provider_effects
            WHERE %s::text IS NULL OR provider_key = %s::text
            ORDER BY created_at, provider_key
            """,
            (key, key),
        ).fetchall()
    return {
        "count": len(rows),
        "items": [
            {
                "key": row["provider_key"],
                "status": row["status"],
                "created_at": row["created_at"].isoformat(),
            }
            for row in rows
        ],
        "by_key": {row["provider_key"]: row["status"] for row in rows},
    }


@app.post("/admin/unavailable")
def set_unavailable(seconds: int = Query(default=5, ge=1, le=120)):
    """Force technical failures for a bounded period (O4.3 experiment)."""
    global UNAVAILABLE_UNTIL
    UNAVAILABLE_UNTIL = time.monotonic() + seconds
    return {"unavailable_for_s": seconds}


@app.get("/config")
def config():
    return {
        "min_delay_ms": MIN_DELAY_MS, "max_delay_ms": MAX_DELAY_MS,
        "fail_rate": FAIL_RATE, "decline_rate": DECLINE_RATE, "seed": SEED,
    }
