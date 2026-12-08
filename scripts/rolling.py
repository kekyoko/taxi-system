"""О6.4: replace app-a and app-b in turn while requests continue through nginx."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from threading import Event
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

from replay import main as replay
from ws_recovery import compose, main as ws_recovery

API = os.environ.get("API_URL", "http://localhost:8080")
TOTAL = int(os.environ.get("ROLLING_REQUESTS", "300"))
WORKERS = int(os.environ.get("ROLLING_WORKERS", "10"))
DIAGNOSTICS = {"app-a": "http://localhost:8001", "app-b": "http://localhost:8002"}


def login(name: str) -> str:
    response = requests.post(
        API + "/v1/auth/login", json={"login": name, "password": "pass123"}, timeout=20
    )
    return response.json().get("token", "") if response.status_code == 200 else ""


def one(session: requests.Session) -> tuple[int, str, float]:
    started = time.perf_counter()
    try:
        response = session.get(
            API + "/v1/rides?limit=1",
            timeout=5,
        )
        return response.status_code, response.headers.get("X-Instance", "?"), (
            time.perf_counter() - started
        ) * 1000
    except requests.RequestException:
        return 0, "?", (time.perf_counter() - started) * 1000


def load(token: str, finished: Event, minimum: int) -> list[tuple[int, str, float]]:
    samples = []
    with requests.Session() as session:
        session.headers["Authorization"] = f"Bearer {token}"
        while not finished.is_set() or len(samples) < minimum:
            samples.append(one(session))
            time.sleep(0.05)
    return samples


def wait_ready(url: str, instance: str) -> None:
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            response = requests.get(url + "/ready", timeout=2)
            if response.status_code == 200 and response.headers.get("X-Instance") == instance:
                return
        except requests.RequestException:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{instance} is not ready at {url}")


def observe_drain(url: str, finished: Event) -> bool:
    while not finished.is_set():
        try:
            response = requests.get(url + "/ready", timeout=0.5)
            if response.status_code == 503 and response.json().get("code") == "shutting_down":
                return True
        except (requests.RequestException, ValueError):
            pass
        finished.wait(0.05)
    return False


def main(*, replace_only: bool = False) -> int:
    if replace_only:
        for instance, url in DIAGNOSTICS.items():
            compose("up", "-d", "--no-deps", "--no-build", "--force-recreate", instance)
            wait_ready(url, instance)
            wait_ready(API, instance)
        return 0
    if TOTAL <= 0 or WORKERS <= 0:
        raise ValueError("ROLLING_REQUESTS and ROLLING_WORKERS must be positive")
    if replay(with_event=True):
        return 1
    passenger = login("passenger1")
    if not passenger:
        print("FAIL: demo logins are unavailable")
        return 2
    for instance, url in DIAGNOSTICS.items():
        wait_ready(url, instance)
    # Build candidate images while the baseline containers are still running.
    compose("build", "app-a", "app-b")
    finished = Event()
    started = time.perf_counter()
    replacements = {}
    drains = {}
    with ThreadPoolExecutor(max_workers=WORKERS + 1) as pool:
        futures = [
            pool.submit(load, passenger, finished, (TOTAL + WORKERS - 1) // WORKERS)
            for _ in range(WORKERS)
        ]
        try:
            time.sleep(1)
            for instance, url in DIAGNOSTICS.items():
                step = time.perf_counter()
                replaced = Event()
                observation = pool.submit(observe_drain, url, replaced)
                try:
                    compose("up", "-d", "--no-deps", "--no-build", "--force-recreate", instance)
                finally:
                    replaced.set()
                drains[instance] = observation.result()
                wait_ready(url, instance)
                wait_ready(API, instance)
                replacements[instance] = round(time.perf_counter() - step, 2)
        finally:
            finished.set()
        samples = [sample for future in futures for sample in future.result()]
    duration = time.perf_counter() - started

    statuses = Counter(code for code, _, _ in samples)
    instances = Counter(name for _, name, _ in samples)
    latencies = [latency for _, _, latency in samples]
    subject_statuses = {409, 422}
    technical = sum(count for code, count in statuses.items() if code != 200 and code not in subject_statuses)
    subject = sum(count for code, count in statuses.items() if code in subject_statuses)
    report = {
        "requests": len(samples),
        "duration_s": round(duration, 2),
        "workers": WORKERS,
        "replacements_s": replacements,
        "observed_drain_503": drains,
        "statuses": dict(statuses),
        "instances": dict(instances),
        "avg_ms": round(sum(latencies) / len(latencies), 1),
        "max_ms": round(max(latencies), 1),
        "technical_errors": technical,
        "technical_error_rate": round(technical / len(samples), 5),
        "subject_deviations": subject,
        "error_rule": "Expected 200; 409/422 are business rejections, other statuses and transport failures are technical",
    }
    print(json.dumps(report, indent=2))
    if technical / len(samples) > 0.005 or set(DIAGNOSTICS) - instances.keys() or not all(drains.values()):
        return 1
    return ws_recovery()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replace-only", action="store_true", help="let an external checker generate the load")
    try:
        sys.exit(main(replace_only=parser.parse_args().replace_only))
    except requests.RequestException as error:
        print(f"rolling experiment failed: {error}")
        sys.exit(2)
