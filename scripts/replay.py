"""O6.2: replay saved requests of the pre-tariffs client against the new server."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

import requests

from check import new_ride, request
from ws_recovery import compose

API = os.environ.get("API_URL", "http://localhost:8080")
SPEC = Path(__file__).resolve().parent.parent / "docs" / "client-v1.json"


def login(name: str) -> str:
    response = requests.post(
        API + "/v1/auth/login", json={"login": name, "password": "pass123"}, timeout=20
    )
    return response.json().get("token", "") if response.status_code == 200 else ""


def free_drivers(token: str) -> None:
    headers = {"Authorization": f"Bearer {token}"}
    drivers = requests.get(API + "/v1/drivers", headers=headers, timeout=20).json()
    for driver in drivers.get("items", []):
        if driver["district"] == "central" and driver["status"] == "offline":
            requests.post(
                API + f"/v1/drivers/{driver['id']}/online", headers=headers, timeout=20
            ).raise_for_status()


def has_field(body: dict, dotted: str) -> bool:
    value: object = body
    for part in dotted.split("."):
        if isinstance(value, dict) and part in value:
            value = value[part]
        else:
            return False
    return True


def replay_legacy_event(token: str, dispatcher: str) -> bool:
    ride = new_ride(token)
    ride.raise_for_status()
    ride_id = ride.json()["id"]
    for action in ("accept", "finish"):
        request("POST", f"/v1/rides/{ride_id}/{action}", dispatcher).raise_for_status()
    compose("stop", "publisher")
    try:
        payment = request(
            "POST", f"/v1/rides/{ride_id}/payments", token,
            json={}, headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        payment.raise_for_status()
        operation = str(uuid.UUID(payment.json()["operation_id"]))
        # Keep the original event ID and reduce the pending body to the old schema.
        updated = compose(
            "exec", "-T", "postgres", "psql", "-U", "taxi", "-d", "taxi", "-v", "ON_ERROR_STOP=1", "-c",
            f"""
            UPDATE outbox_events SET payload = jsonb_build_object('operation_id', payload->'operation_id')
            WHERE aggregate_id = '{operation}' AND event_type = 'payment.requested' AND published_at IS NULL
            RETURNING id, schema_version, payload
            """,
            capture=True,
        )
        if "UPDATE 1" not in updated.splitlines():
            raise RuntimeError("Expected exactly one unpublished event to replay")
        print(updated.strip())
    finally:
        compose("start", "publisher")

    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        response = request("GET", f"/v1/operations/{operation}", token)
        response.raise_for_status()
        result = response.json()
        if result["status"] in ("succeeded", "failed"):
            effects = request("GET", "/sim/effects").json()["by_key"]
            expected = "succeeded" if result["status"] == "succeeded" else "declined"
            verified = result["version"] == 2 and effects.get(operation) == expected
            print(f"{'PASS' if verified else 'FAIL'}  legacy payment.requested: {result['status']}")
            return verified
        time.sleep(1)
    print("FAIL  legacy payment.requested: operation did not finish")
    return False


def main(*, with_event: bool = False) -> int:
    token = login("passenger1")
    dispatcher = login("dispatcher")
    if not token or not dispatcher:
        print("FAIL: demo logins are unavailable")
        return 2
    free_drivers(dispatcher)

    steps = json.loads(SPEC.read_text(encoding="utf-8"))["steps"]
    saved: dict[str, dict[str, str]] = {}
    keys: dict[str, str] = {}
    failures = 0
    for step in steps:
        path = step["path"]
        for name, values in saved.items():
            path = path.replace("{" + name + "}", values.get("id", ""))
        headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
        if step.get("idempotent"):
            keys[step["name"]] = str(uuid.uuid4())
        if "same_key_as" in step:
            keys[step["name"]] = keys[step["same_key_as"]]
        if "same_key_as" in step or step.get("idempotent"):
            headers["Idempotency-Key"] = keys[step["name"]]
        if "if_match_from" in step:
            headers["If-Match"] = saved[step["if_match_from"]].get("etag", '"1"')

        response = requests.request(
            step["method"], API + path, json=step.get("body"), headers=headers, timeout=20
        )
        body = response.json() if response.content else {}
        ok = response.status_code == step["status"]
        if "same_id_as" in step:
            ok = ok and body.get("id") == saved[step["same_id_as"]].get("id")
        ok = ok and all(has_field(body, field) for field in step.get("fields", []))
        print(f"{'PASS' if ok else 'FAIL'}  {step['name']}: {response.status_code}")
        failures += 0 if ok else 1
        if step.get("save"):
            saved[step["save"]] = {
                "id": str(body.get("id", "")),
                "etag": response.headers.get("ETag", '"1"'),
            }
    print(f"Replayed {len(steps)} saved requests; failures: {failures}")
    for ride_id in {value["id"] for value in saved.values() if value["id"]}:
        requests.post(
            API + f"/v1/rides/{ride_id}/cancel", headers={"Authorization": f"Bearer {token}"}, timeout=20
        ).raise_for_status()
    if with_event and not failures and not replay_legacy_event(token, dispatcher):
        failures += 1
    return 1 if failures else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--with-event", action="store_true", help="also replay a legacy event on the Compose demo stack")
    try:
        sys.exit(main(with_event=parser.parse_args().with_event))
    except requests.RequestException as error:
        print(f"replay failed: {error}")
        sys.exit(2)
