"""Unit tests with an in-memory MongoDB (mongomock) - no cloud account needed.

Run:  pip install -r service/requirements.txt pytest mongomock && pytest -v
"""

import base64
import hashlib
import json
import os
import sys
import time

import jwt
import mongomock
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "service"))
import main  # noqa: E402

SIGNING_KEY = "sig_test_current_key"


@pytest.fixture
def db(monkeypatch):
    fake = mongomock.MongoClient()["sensors"]
    monkeypatch.setattr(main, "_db", fake)
    return fake


@pytest.fixture
def client():
    main.app.config["TESTING"] = True
    return main.app.test_client()


def post(client, payload, message_id="msg-1", headers=None):
    body = json.dumps(payload) if not isinstance(payload, (bytes, str)) else payload
    return client.post(
        "/ingest",
        data=body,
        content_type="application/json",
        headers={"Upstash-Message-Id": message_id, **(headers or {})},
    )


def qstash_signature(body: bytes, key=SIGNING_KEY, exp_in=300):
    """Build a JWT exactly like QStash does (HS256, body hash claim)."""
    now = int(time.time())
    claims = {
        "iss": "Upstash",
        "sub": "https://example.onrender.com/ingest",
        "iat": now,
        "nbf": now,
        "exp": now + exp_in,
        "body": base64.urlsafe_b64encode(hashlib.sha256(body).digest()).decode(),
    }
    return jwt.encode(claims, key, algorithm="HS256")


HOT = {"event_id": "evt-hot-1", "sensor_id": "sensor-01", "temperature": 37.2}
NORMAL = {"event_id": "evt-ok-1", "sensor_id": "sensor-01", "temperature": 22.0}


# ------------------------------------------------------------ tests
def test_classify():
    assert main.classify(25) is None
    assert main.classify(30) is None  # threshold is strict ">"
    assert main.classify(31) == "WARNING"
    assert main.classify(45) == "CRITICAL"


def test_normal_reading_creates_no_alert(db):
    result = main.process_reading(db, main.validate_reading(NORMAL))
    assert result["result"] == "normal"
    assert db.readings.find_one({"_id": "evt-ok-1"}) is not None
    assert db.alerts.count_documents({}) == 0


def test_threshold_exceeded_creates_alert(db):
    result = main.process_reading(db, main.validate_reading(HOT))
    assert result["result"] == "alert_created"
    alert = db.alerts.find_one({"_id": "evt-hot-1"})
    assert alert["severity"] == "WARNING"
    assert alert["duplicates_ignored"] == 0


def test_republished_event_creates_single_alert(db):
    """THE key requirement: same event 3x -> exactly 1 alert."""
    results = [main.process_reading(db, main.validate_reading(HOT), f"m-{i}")["result"] for i in range(3)]
    assert results == ["alert_created", "duplicate_ignored", "duplicate_ignored"]
    assert db.alerts.count_documents({}) == 1
    assert db.alerts.find_one({"_id": "evt-hot-1"})["duplicates_ignored"] == 2
    assert db.readings.count_documents({}) == 1


def test_push_endpoint_end_to_end(db, client):
    for i in range(3):  # QStash gives each republish a NEW message id
        r = post(client, HOT, message_id=f"msg-{i}")
        assert r.status_code == 200
    assert db.alerts.count_documents({}) == 1
    assert db.alerts.find_one({"_id": "evt-hot-1"})["first_message_id"] == "msg-0"


def test_get_alert_endpoint(db, client):
    post(client, HOT)
    r = client.get("/api/alerts/evt-hot-1")
    assert r.status_code == 200 and r.get_json()["temperature"] == 37.2
    assert client.get("/api/alerts/missing").status_code == 404


def test_summary_endpoint(db, client):
    post(client, HOT)
    post(client, HOT, message_id="msg-2")
    post(client, NORMAL)
    data = client.get("/api/summary").get_json()
    assert data["readings_count"] == 2
    assert data["alerts_count"] == 1
    assert data["duplicates_ignored"] == 1


@pytest.mark.parametrize(
    "bad",
    [
        {"sensor_id": "s", "temperature": 40},  # missing event_id
        {"event_id": "e", "sensor_id": "s", "temperature": "hot"},  # not a number
        {"event_id": "a/b", "sensor_id": "s", "temperature": 40},  # invalid id
        '{"event_id": "e", "sensor_id": "s", "temperature": NaN}',  # not finite
        '{"event_id": "e", "sensor_id": "s", "temperature": Infinity}',  # not finite
        "this is not json",
    ],
)
def test_invalid_payload_is_acked_not_stored(db, client, bad):
    r = post(client, bad)
    assert r.status_code == 200 and r.get_json()["result"] == "rejected"
    assert db.alerts.count_documents({}) == 0


@pytest.fixture
def auth_on(monkeypatch):
    monkeypatch.setenv("VERIFY_PUSH_AUTH", "true")
    monkeypatch.setenv("QSTASH_CURRENT_SIGNING_KEY", SIGNING_KEY)
    monkeypatch.setenv("QSTASH_NEXT_SIGNING_KEY", "sig_test_next_key")


def test_push_auth_required_when_enabled(db, client, auth_on):
    assert post(client, HOT).status_code == 401
    assert db.alerts.count_documents({}) == 0


def test_valid_qstash_signature_accepted(db, client, auth_on):
    body = json.dumps(HOT).encode()
    for key in (SIGNING_KEY, "sig_test_next_key"):  # both rotation keys work
        r = post(client, body.decode(), headers={"Upstash-Signature": qstash_signature(body, key)})
        assert r.status_code == 200
    assert db.alerts.count_documents({}) == 1


def test_tampered_or_forged_signature_rejected(db, client, auth_on):
    body = json.dumps(HOT).encode()
    other = json.dumps({**HOT, "temperature": 99}).encode()
    # signature made for a different body
    assert post(client, body.decode(), headers={"Upstash-Signature": qstash_signature(other)}).status_code == 401
    # signature made with a wrong key
    assert post(client, body.decode(), headers={"Upstash-Signature": qstash_signature(body, "wrong")}).status_code == 401
    # expired signature
    assert post(client, body.decode(), headers={"Upstash-Signature": qstash_signature(body, exp_in=-60)}).status_code == 401
    assert db.alerts.count_documents({}) == 0
