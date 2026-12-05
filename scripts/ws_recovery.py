"""Verify WebSocket fan-out, boundary reconciliation and gateway restart (О5.1–О5.3)."""

import json
import os
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

from websocket import ABNF, create_connection

from check import API, WS_URL, login, new_ride, request

ROOT = Path(__file__).resolve().parent.parent


def compose(*args: str, capture: bool = False) -> str:
    result = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, check=True, timeout=180,
        capture_output=capture, text=True,
    )
    return result.stdout or ""


def connect(stack: ExitStack, token: str):
    ticket = request("POST", "/v1/ws-tickets", token)
    ticket.raise_for_status()
    socket = create_connection(
        f"{WS_URL}/v1/ws?ticket={ticket.json()['ticket']}",
        origin=os.environ.get("CLIENT_ORIGIN", API),
        timeout=12,
    )
    stack.callback(socket.close)
    hello = json.loads(socket.recv())
    if hello.get("type") != "connected":
        raise RuntimeError(f"Unexpected WebSocket hello: {hello}")
    return socket, hello["gateway"]


def expect(socket, *, ride_id=None, close_code=None):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        opcode, data = socket.recv_data()
        if opcode == ABNF.OPCODE_CLOSE:
            actual = int.from_bytes(data[:2], "big")
            if actual == close_code:
                return actual
            raise RuntimeError(f"Unexpected WebSocket close: {actual}, expected {close_code}")
        if opcode == ABNF.OPCODE_TEXT and ride_id is not None:
            message = json.loads(data)
            if message.get("type") == "driver.assigned" and message.get("payload", {}).get("ride_id") == ride_id:
                return message
    raise RuntimeError("Expected WebSocket frame not received")


def head(token: str) -> int:
    response = request("GET", "/v1/me/notifications/head", token)
    response.raise_for_status()
    return response.json()["head"]


def history(token: str, after: int, before: int) -> list[dict]:
    rows = []
    while after < before:
        response = request("GET", f"/v1/me/notifications?after={after}&limit=50", token)
        response.raise_for_status()
        page = [item for item in response.json()["items"] if item["seq"] <= before]
        if not page:
            break
        rows.extend(page)
        after = page[-1]["seq"]
    return rows


def main() -> int:
    token = login("passenger1")
    if not token:
        raise RuntimeError("Could not authenticate demo passenger")
    rides = []

    def cancel_rides() -> None:
        for ride in rides:
            request("POST", f"/v1/rides/{ride}/cancel", token).raise_for_status()
        rides.clear()

    with ExitStack() as stack:
        stack.callback(cancel_rides)
        first_head = head(token)
        first, gateway = connect(stack, token)
        second, other_gateway = connect(stack, token)
        if gateway == other_gateway:
            raise RuntimeError("The two simultaneous sockets must be on different gateways")

        # This event commits after both sockets subscribe and before reading head.
        created = new_ride(token)
        created.raise_for_status()
        rides.append(created.json()["id"])
        current_head = head(token)
        first_message = expect(first, ride_id=rides[-1])
        second_message = expect(second, ride_id=rides[-1])
        rows = history(token, first_head, current_head)
        event_id = first_message["id"]
        if (event_id, first_message["seq"]) != (second_message["id"], second_message["seq"]):
            raise RuntimeError("Gateways delivered different notification IDs or positions")
        if sum(row["id"] == event_id and row["seq"] == first_message["seq"] for row in rows) != 1:
            raise RuntimeError("The buffered notification must appear exactly once in history")

        stopped = False
        try:
            stopped = True
            compose("stop", gateway)
            expect(first, close_code=1012)
            created = new_ride(token)
            created.raise_for_status()
            rides.append(created.json()["id"])
            missed = expect(second, ride_id=rides[-1])
        finally:
            if stopped:
                compose("start", gateway)

        restored, restored_gateway = connect(stack, token)
        recovered = history(token, current_head, head(token))
        if sum(row["id"] == missed["id"] and row["seq"] == missed["seq"] for row in recovered) != 1:
            raise RuntimeError("Reconnect did not recover exactly one copy of the missed notification")
        cancel_rides()
        request("POST", "/v1/auth/logout", token).raise_for_status()
        expect(restored, close_code=1008)
        expect(second, close_code=1008)
        print(f"PASS: {gateway} + {other_gateway}, 1012 on stop, catch-up via {restored_gateway}, 1008 on logout")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
