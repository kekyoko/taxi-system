"""Publish simulated positions for rides in progress."""

import logging
import time

import httpx

from .config import settings
from .db import connection, insert_notification, insert_outbox, transaction

INTERVAL_SECONDS = 10
logger = logging.getLogger("taxi.app")


def publish_positions() -> None:
    tick = int(time.time()) // INTERVAL_SECONDS
    with connection() as conn:
        rides = conn.execute(
            """
            SELECT r.id, d.lat, d.lon
            FROM rides r JOIN drivers d ON d.id = r.driver_id
            WHERE r.status = 'riding' AND (r.position_tick IS NULL OR r.position_tick < %s)
              AND d.lat IS NOT NULL AND d.lon IS NOT NULL
            ORDER BY r.position_tick NULLS FIRST, r.id LIMIT 50
            """,
            (tick,),
        ).fetchall()
    with httpx.Client(timeout=2.0) as client:
        for ride in rides:
            ride_id = ride["id"]
            try:
                response = client.get(
                    f"{settings.sim_url}/position/{ride_id}",
                    params={"tick": tick, "lat": float(ride["lat"]), "lon": float(ride["lon"])},
                )
                response.raise_for_status()
            except httpx.HTTPError as error:
                logger.warning('{"event":"position.provider_unavailable","type":"%s"}', type(error).__name__)
                return
            coordinates = response.json()
            with transaction() as conn:
                updated = conn.execute(
                    """
                    UPDATE rides SET position_tick=%s
                    WHERE id=%s AND status='riding' AND (position_tick IS NULL OR position_tick < %s)
                    RETURNING user_id, driver_id, version
                    """,
                    (tick, ride_id, tick),
                ).fetchone()
                if updated is None:
                    continue
                event_id = f"position-{ride_id}-{tick}"
                payload = {"ride_id": ride_id, "driver_id": updated["driver_id"], **coordinates}
                insert_outbox(
                    conn, event_id=event_id, channel="domain-events", event_type="car.position",
                    aggregate_type="ride", aggregate_id=ride_id, version=updated["version"], payload=payload,
                )
                insert_notification(
                    conn, event_id=event_id, user_id=updated["user_id"],
                    event_type="car.position", payload=payload,
                )
