"""
Sensor Anomaly Detector - web service (runs on Render, free tier).

Flow:
  Simulator -> Upstash QStash (message queue) -> HTTPS push -> POST /ingest (this service)
           -> store reading in MongoDB Atlas
           -> if temperature > threshold: create ONE alert in MongoDB

Idempotency (the key requirement):
  Every reading carries a business id `event_id`. The alert document `_id` *is*
  the event_id and is written with `insert_one()`. MongoDB enforces a unique
  index on `_id`, so a second insert fails with DuplicateKeyError. Whether
  QStash redelivers a message or the simulator republishes the same event,
  only one alert exists. Duplicates are counted (duplicates_ignored) so we can
  *prove* it in the demo.
"""

import base64
import hashlib
import json
import logging
import math
import os
from datetime import datetime, timezone

from flask import Flask, jsonify, render_template, request
from pymongo.errors import DuplicateKeyError

# ---------------------------------------------------------------- config
TEMP_THRESHOLD = float(os.environ.get("TEMP_THRESHOLD", "30"))
CRITICAL_MARGIN = float(os.environ.get("CRITICAL_MARGIN", "10"))
READINGS = os.environ.get("READINGS_COLLECTION", "readings")
ALERTS = os.environ.get("ALERTS_COLLECTION", "alerts")
DB_NAME = os.environ.get("MONGODB_DB", "sensors")

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("sensor-service")

app = Flask(__name__)

_db = None


def get_db():
    """Lazily create the MongoDB client (lets tests inject a fake)."""
    global _db
    if _db is None:
        import certifi
        from pymongo import DESCENDING, MongoClient

        uri = os.environ.get("MONGODB_URI", "mongodb://localhost:27017")
        tls = {"tlsCAFile": certifi.where()} if uri.startswith("mongodb+srv") else {}
        _db = MongoClient(uri, serverSelectionTimeoutMS=10000, **tls)[DB_NAME]
        _db[READINGS].create_index([("timestamp", DESCENDING)])
        _db[ALERTS].create_index([("created_at", DESCENDING)])
    return _db


def now_iso():
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------- domain logic
class InvalidReading(ValueError):
    pass


def validate_reading(data):
    """Check the JSON payload sent by the simulator."""
    if not isinstance(data, dict):
        raise InvalidReading("payload must be a JSON object")
    for field in ("event_id", "sensor_id"):
        if not isinstance(data.get(field), str) or not data[field].strip():
            raise InvalidReading(f"'{field}' is required (non-empty string)")
    if "/" in data["event_id"]:
        raise InvalidReading("'event_id' must not contain '/'")
    temp = data.get("temperature")
    if isinstance(temp, bool) or not isinstance(temp, (int, float)):
        raise InvalidReading("'temperature' must be a number")
    if not math.isfinite(temp):
        # json.loads accepts NaN / Infinity, which would break sorting and alerts.
        raise InvalidReading("'temperature' must be a finite number")
    return {
        "event_id": data["event_id"].strip(),
        "sensor_id": data["sensor_id"].strip(),
        "temperature": float(temp),
        "timestamp": data.get("timestamp") or now_iso(),
    }


def classify(temperature):
    """Return None (normal), 'WARNING' or 'CRITICAL'."""
    if temperature > TEMP_THRESHOLD + CRITICAL_MARGIN:
        return "CRITICAL"
    if temperature > TEMP_THRESHOLD:
        return "WARNING"
    return None


def process_reading(db, reading, message_id=None):
    """Store the reading and create at most one alert per event_id."""
    event_id = reading["event_id"]
    severity = classify(reading["temperature"])

    # Readings are idempotent too: same event_id -> same document (overwrite).
    db[READINGS].replace_one(
        {"_id": event_id},
        {**reading, "anomaly": severity is not None, "received_at": now_iso()},
        upsert=True,
    )

    if severity is None:
        return {"result": "normal", "event_id": event_id}

    try:
        db[ALERTS].insert_one(
            {
                "_id": event_id,  # unique -> atomic "create only if absent"
                **reading,
                "severity": severity,
                "threshold": TEMP_THRESHOLD,
                "message": (
                    f"{reading['sensor_id']} reported {reading['temperature']:.1f}°C "
                    f"(threshold {TEMP_THRESHOLD:.1f}°C)"
                ),
                "first_message_id": message_id,
                "created_at": now_iso(),
                "duplicates_ignored": 0,
            }
        )
        log.info("ALERT created %s %s %.1f", event_id, severity, reading["temperature"])
        return {"result": "alert_created", "event_id": event_id, "severity": severity}
    except DuplicateKeyError:
        db[ALERTS].update_one(
            {"_id": event_id},
            {"$inc": {"duplicates_ignored": 1}, "$set": {"last_duplicate_at": now_iso()}},
        )
        log.info("Duplicate event %s ignored (alert already exists)", event_id)
        return {"result": "duplicate_ignored", "event_id": event_id}


# ---------------------------------------------------------------- push auth
def _b64url_sha256(body: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(body).digest()).decode().rstrip("=")


def push_request_is_authorized(body: bytes):
    """Verify the `Upstash-Signature` JWT that QStash attaches to every push.

    The JWT is signed (HS256) with the QStash signing key and contains a hash of
    the body, so nobody else can post fake readings or tamper with them.
    QStash rotates keys, so both the current and the next key are accepted.
    """
    if os.environ.get("VERIFY_PUSH_AUTH", "false").lower() != "true":
        return True
    token = request.headers.get("Upstash-Signature", "")
    if not token:
        return False
    import jwt

    keys = [os.environ.get("QSTASH_CURRENT_SIGNING_KEY"), os.environ.get("QSTASH_NEXT_SIGNING_KEY")]
    for key in filter(None, keys):
        try:
            claims = jwt.decode(
                token, key, algorithms=["HS256"], issuer="Upstash", options={"verify_aud": False}
            )
        except jwt.PyJWTError:
            continue
        expected_url = os.environ.get("PUBLIC_INGEST_URL")
        if expected_url and claims.get("sub") != expected_url:
            log.warning("Push token for wrong URL: %s", claims.get("sub"))
            return False
        if claims.get("body", "").rstrip("=") != _b64url_sha256(body):
            log.warning("Push body hash mismatch")
            return False
        return True
    log.warning("Push token rejected (bad signature or expired)")
    return False


# ---------------------------------------------------------------- routes
@app.post("/ingest")
def ingest():
    body = request.get_data()
    if not push_request_is_authorized(body):
        return jsonify(error="unauthorized"), 401

    message_id = request.headers.get("Upstash-Message-Id") or request.headers.get("X-Message-Id")
    try:
        reading = validate_reading(json.loads(body.decode("utf-8")))
    except (ValueError, UnicodeDecodeError) as exc:
        # Poison message: ack it with 2xx (so QStash does not retry) but log it.
        log.error("Rejected message %s: %s", message_id, exc)
        return jsonify(result="rejected", reason=str(exc)), 200

    # MongoDB errors propagate -> HTTP 500 -> QStash retries.
    # Retrying is safe because processing is idempotent.
    return jsonify(process_reading(get_db(), reading, message_id)), 200


@app.get("/")
def dashboard():
    return render_template("index.html", threshold=TEMP_THRESHOLD)


@app.get("/healthz")
def healthz():
    return jsonify(status="ok", threshold=TEMP_THRESHOLD, critical_at=TEMP_THRESHOLD + CRITICAL_MARGIN)


@app.get("/api/summary")
def summary():
    db = get_db()
    readings = list(db[READINGS].find({}, {"_id": 0}).sort("timestamp", -1).limit(120))
    alerts = list(db[ALERTS].find({}, {"_id": 0}).sort("created_at", -1).limit(50))
    return jsonify(
        threshold=TEMP_THRESHOLD,
        critical_at=TEMP_THRESHOLD + CRITICAL_MARGIN,
        readings_count=db[READINGS].count_documents({}),
        alerts_count=db[ALERTS].count_documents({}),
        duplicates_ignored=sum(a.get("duplicates_ignored", 0) for a in alerts),
        readings=list(reversed(readings)),
        alerts=alerts,
    )


@app.get("/api/alerts/<event_id>")
def get_alert(event_id):
    doc = get_db()[ALERTS].find_one({"_id": event_id}, {"_id": 0})
    if doc is None:
        return jsonify(error="no alert for this event_id"), 404
    return jsonify(doc)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), debug=True)
