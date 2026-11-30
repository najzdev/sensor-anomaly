"""
Temperature sensor simulator -> Upstash QStash -> your web service.

Needs two environment variables (see .env.example):
  QSTASH_TOKEN  - from the Upstash console (QStash tab)
  SERVICE_URL   - your Render URL, e.g. https://sensor-anomaly.onrender.com

Examples
  # 60 readings from 3 sensors, one per second, ~15% spikes, ~30% of spikes republished
  python simulator.py --count 60

  # Idempotency demo: publish ONE hot event 3 times
  python simulator.py --duplicate-demo

  # Local testing without QStash: POST straight to the service
  python simulator.py --direct --service-url http://localhost:8080
"""

import argparse
import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone

import requests

GREEN, YELLOW, RED, CYAN, RESET = "\033[92m", "\033[93m", "\033[91m", "\033[96m", "\033[0m"


def make_reading(sensor_id, step, anomaly_rate, base):
    """Realistic temperature: base + slow daily wave + noise, sometimes a spike."""
    temp = base + 2.5 * math.sin(step / 10) + random.gauss(0, 0.6)
    is_spike = random.random() < anomaly_rate
    if is_spike:
        temp += random.uniform(10, 25)
    return {
        "event_id": f"evt-{uuid.uuid4().hex[:12]}",
        "sensor_id": sensor_id,
        "temperature": round(temp, 2),
        "unit": "C",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }, is_spike


class Publisher:
    """Sends a reading either through QStash (default) or directly to the service."""

    def __init__(self, args):
        self.ingest_url = args.service_url.rstrip("/") + "/ingest"
        self.direct = args.direct
        self.threshold = args.threshold
        self.session = requests.Session()
        if self.direct:
            self.url = self.ingest_url
            self.headers = {"Content-Type": "application/json"}
        else:
            if not args.qstash_token:
                raise SystemExit("Set QSTASH_TOKEN (or pass --qstash-token), or use --direct.")
            # QStash pushes the body to the URL after /publish/, retrying on non-2xx.
            self.url = f"{args.qstash_url.rstrip('/')}/v2/publish/{self.ingest_url}"
            self.headers = {
                "Authorization": f"Bearer {args.qstash_token}",
                "Content-Type": "application/json",
                "Upstash-Retries": "3",
            }

    def describe(self):
        return f"{self.ingest_url} (direct)" if self.direct else f"QStash -> {self.ingest_url}"

    def send(self, reading):
        data = json.dumps(reading)
        if self.direct:
            msg_id = f"direct-{uuid.uuid4().hex[:8]}"
            r = self.session.post(self.url, data=data, headers={**self.headers, "X-Message-Id": msg_id}, timeout=90)
            r.raise_for_status()
            return msg_id
        r = self.session.post(self.url, data=data, headers=self.headers, timeout=30)
        r.raise_for_status()
        return r.json().get("messageId", "?")


def publish(publisher, reading, note=""):
    msg_id = publisher.send(reading)
    color = RED if reading["temperature"] > publisher.threshold else GREEN
    print(
        f"{CYAN}{reading['sensor_id']:<10}{RESET} {color}{reading['temperature']:6.2f}°C{RESET}  "
        f"event={reading['event_id']}  msg={msg_id} {note}"
    )
    return msg_id


def run_stream(args, publisher):
    sensors = [f"sensor-{i + 1:02d}" for i in range(args.sensors)]
    bases = {s: random.uniform(19, 24) for s in sensors}
    sent = dupes = spikes = 0
    print(f"Publishing to {publisher.describe()}  (Ctrl+C to stop)\n")
    try:
        step = 0
        while args.count == 0 or sent < args.count:
            for sensor in sensors:
                reading, spike = make_reading(sensor, step, args.anomaly_rate, bases[sensor])
                publish(publisher, reading, f"{RED}⚠ spike{RESET}" if spike else "")
                sent += 1
                spikes += spike
                if spike and random.random() < args.duplicate_rate:
                    # Republish the SAME event (same event_id) -> must not create a 2nd alert
                    publish(publisher, reading, f"{YELLOW}↻ republished duplicate{RESET}")
                    dupes += 1
                if args.count and sent >= args.count:
                    break
            step += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    print(f"\nDone: {sent} readings, {spikes} spikes, {dupes} duplicates republished.")
    print(f"Expected in MongoDB: {spikes} alerts (duplicates must NOT add alerts).")


def run_duplicate_demo(args, publisher):
    reading = {
        "event_id": args.event_id or f"demo-{uuid.uuid4().hex[:8]}",
        "sensor_id": "sensor-demo",
        "temperature": 42.5,
        "unit": "C",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    print(f"Publishing the SAME event {args.repeat} times: event_id={reading['event_id']}\n")
    for i in range(args.repeat):
        publish(publisher, reading, f"(copy {i + 1}/{args.repeat})")
    print(f"\n✅ Now check the dashboard: exactly ONE alert for {reading['event_id']}")
    print(f"   with 'duplicates ignored' = {args.repeat - 1}.")
    print(f"   Or: curl {args.service_url.rstrip('/')}/api/alerts/{reading['event_id']}")


def main():
    p = argparse.ArgumentParser(description="Temperature sensor simulator (QStash)")
    p.add_argument("--service-url", default=os.environ.get("SERVICE_URL"), help="your service URL (or $SERVICE_URL)")
    p.add_argument("--qstash-token", default=os.environ.get("QSTASH_TOKEN"), help="or $QSTASH_TOKEN")
    p.add_argument("--qstash-url", default=os.environ.get("QSTASH_URL", "https://qstash.upstash.io"))
    p.add_argument("--direct", action="store_true", help="skip QStash, POST straight to the service")
    p.add_argument("--sensors", type=int, default=3)
    p.add_argument("--count", type=int, default=60, help="total readings (0 = forever)")
    p.add_argument("--interval", type=float, default=1.0, help="seconds between rounds")
    p.add_argument(
        "--threshold",
        type=float,
        default=float(os.environ.get("TEMP_THRESHOLD", "30")),
        help="temperature shown in red above this value (or $TEMP_THRESHOLD)",
    )
    p.add_argument("--anomaly-rate", type=float, default=0.15)
    p.add_argument("--duplicate-rate", type=float, default=0.3, help="chance a spike is republished")
    p.add_argument("--duplicate-demo", action="store_true", help="publish one hot event several times")
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--event-id", help="event id for --duplicate-demo")
    args = p.parse_args()

    if not args.service_url:
        p.error("set SERVICE_URL or pass --service-url")
    publisher = Publisher(args)
    if args.duplicate_demo:
        run_duplicate_demo(args, publisher)
    else:
        run_stream(args, publisher)


if __name__ == "__main__":
    main()
