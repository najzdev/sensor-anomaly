# 🌡️ Sensor Anomaly Detector: Upstash QStash · Render · MongoDB Atlas

A simulator publishes temperature readings to a **QStash** message queue. QStash pushes each one to a
web service on **Render**, which stores it in **MongoDB Atlas** and records an **alert** when the
temperature goes above a threshold.
**Publishing the same event again never creates a second alert.** It only increases a `duplicates_ignored` counter.

All three services have a **free tier that needs no credit card**.

![Dashboard](dashboard-preview.png)

---

## 1. Architecture

```mermaid
flowchart LR
    S[🐍 Simulator<br/>simulator.py] -- JSON reading --> Q[(Upstash QStash<br/>message queue)]
    Q -- HTTPS push + signed JWT<br/>retries on error --> R[☁️ Render web service<br/>sensor-anomaly<br/>POST /ingest]
    R -- upsert readings/{event_id} --> M[(🍃 MongoDB Atlas)]
    R -- insert alerts/{event_id}<br/>only if temp > threshold --> M
    U[👩‍🏫 Browser] -- GET / --> R
    R -- /api/summary --> U
```

| Component | Role |
|---|---|
| `simulator/simulator.py` | Generates realistic readings (base + wave + noise), random spikes, and republishes some spikes on purpose |
| Upstash QStash | Serverless message queue. Decouples producers from the processing service, pushes each message over HTTPS, signs it, and retries with back-off |
| Render web service `sensor-anomaly` | Docker container. Verifies the signature, validates, detects anomalies, writes to MongoDB, serves the live dashboard |
| MongoDB Atlas `readings` / `alerts` | Stores every reading / one document per anomalous event |

### Message format
```json
{ "event_id": "evt-3fa9c2d1b7e4", "sensor_id": "sensor-01", "temperature": 37.4,
  "unit": "C", "timestamp": "2026-11-20T10:15:00+00:00" }
```

### Anomaly rule
| Temperature | Result |
|---|---|
| ≤ 30 °C (`TEMP_THRESHOLD`) | normal, no alert |
| > 30 °C | **WARNING** alert |
| > 40 °C (threshold + `CRITICAL_MARGIN`) | **CRITICAL** alert |

---

## 2. ⭐ How the "only one alert" guarantee works (idempotency)

Duplicates come from two places:
1. **QStash delivers at least once.** If the service is slow, asleep or returns an error, QStash sends the message again.
2. **The producer republishes the same event.** QStash then gives it a *new* message ID. So deduplicating on the message ID is **not enough**.

**Solution:** deduplicate on the business key `event_id`.

```python
try:
    db.alerts.insert_one({"_id": event_id, ...})   # _id is unique -> fails if it exists
except DuplicateKeyError:
    db.alerts.update_one({"_id": event_id}, {"$inc": {"duplicates_ignored": 1}})
```

- MongoDB always has a **unique index on `_id`**, so `insert_one()` is an **atomic** check-and-insert. Two copies processed at the same moment by two workers still give one winner and one `DuplicateKeyError`, so there is no race condition. A "read, then write" approach would have one.
- Readings use `replace_one(..., upsert=True)` on `_id = event_id`, so they are idempotent too (the same document gets overwritten).
- **Error strategy:**
  - MongoDB error → HTTP 500 → QStash retries. This is safe because processing is idempotent.
  - Invalid JSON (a poison message) → HTTP 200 (acknowledged, logged) so it is not retried forever.
- **Security:** every push carries an `Upstash-Signature` JWT signed with your QStash signing key. It includes a SHA-256 hash of the body. The service rejects (401) anything unsigned, forged, expired or modified.

---

## 3. 🚀 Steps to launch

You need: a **GitHub** account, plus free accounts on **MongoDB Atlas**, **Upstash** and **Render**
(you can sign up to all three with your GitHub account). No card is asked for the free tiers.

### Step 1: Put the project on GitHub
Create an empty repository on github.com (private is fine), then in this folder:
```bash
git init && git add . && git commit -m "Sensor anomaly detector"
git branch -M main
git remote add origin https://github.com/username/sensor-anomaly.git
git push -u origin main
```

### Step 2: Create the database (MongoDB Atlas, ~3 min)
1. On [cloud.mongodb.com](https://cloud.mongodb.com) create a project, then **Create cluster → M0 (Free)**. Pick a region close to you.
2. **Database Access → Add new database user**: choose a username and password (avoid special characters like `@ : /` to keep the URL simple).
3. **Network Access → Add IP address → Allow access from anywhere** (`0.0.0.0/0`). Render does not have a fixed IP, so this is needed.
4. **Connect → Drivers → Python**: copy the connection string, which looks like
   `mongodb+srv://USER:PASSWORD@cluster0.xxxxx.mongodb.net/?retryWrites=true&w=majority`.
   Replace `<password>` with your real password. This is your `MONGODB_URI`.

### Step 3: Get the queue keys (Upstash QStash, ~1 min)
On [console.upstash.com](https://console.upstash.com) open the **QStash** tab. Copy:
- `QSTASH_TOKEN` (used by the simulator to publish)
- `QSTASH_CURRENT_SIGNING_KEY` and `QSTASH_NEXT_SIGNING_KEY` (used by the service to verify pushes)
- the QStash URL, if it shows one different from `https://qstash.upstash.io`

### Step 4: Deploy the service (Render, ~5 min)
1. On [dashboard.render.com](https://dashboard.render.com): **New → Blueprint**, connect GitHub and pick your repository.
   Render reads `render.yaml` and creates a free Docker web service called `sensor-anomaly`.
2. It asks for the secret values: paste `MONGODB_URI`, `QSTASH_CURRENT_SIGNING_KEY`, `QSTASH_NEXT_SIGNING_KEY`.
3. Wait for the build to finish. Your URL looks like `https://sensor-anomaly-xxxx.onrender.com`. Open it: the dashboard appears.

> If you prefer not to use the Blueprint: **New → Web Service**, pick the repo, Language **Docker**,
> Root Directory `service`, Instance type **Free**, then add the same environment variables plus `VERIFY_PUSH_AUTH=true`.

### Step 5: Run the simulator on your PC
```bash
cp .env.example .env        # then edit .env: SERVICE_URL and QSTASH_TOKEN
set -a; source .env; set +a

python3 -m venv .venv && source .venv/bin/activate
pip install -r simulator/requirements.txt
python simulator/simulator.py --count 60
```
Watch the dashboard: the curves move, spikes above the red dashed line turn into alerts,
and republished spikes show up as **"×1 blocked"**.

Useful options: `--sensors 5`, `--interval 0.5`, `--anomaly-rate 0.3`, `--duplicate-rate 0.5`, `--count 0` (run forever).

> ⏰ **Render free services sleep after ~15 minutes without traffic** and need about a minute to wake up.
> Open the dashboard first, a minute before the demo. If a push arrives while it sleeps, QStash simply retries (that's the at-least-once delivery in action).

### Step 6: Prove the "single alert" requirement
```bash
python simulator/simulator.py --duplicate-demo --repeat 3 --event-id demo-prof-1
```
or, without Python:
```bash
./scripts/demo_duplicate.sh demo-prof-2
```
Result: **one** document `alerts/demo-prof-1` with `"duplicates_ignored": 2`.
You can also show it in **Atlas → Browse Collections → sensors → alerts**,
and each delivery in **Upstash console → QStash → Logs**.

### Step 7: Run the tests (optional, no account needed)
```bash
pip install -r service/requirements.txt pytest mongomock
pytest -v
```
There are 14 tests, including `test_republished_event_creates_single_alert` and signature checks.

### Running everything on your PC (no accounts at all)
Handy for development, or as a backup if the internet fails during the demo:
```bash
docker compose up --build          # MongoDB + the service on http://localhost:8080
python simulator/simulator.py --direct --service-url http://localhost:8080 --count 60
```
`--direct` skips the queue and posts straight to the service (no signature check locally).

### Free-tier notes
- **QStash** free plan has a daily message limit. One simulator run of 60 readings uses about 70 messages, which is fine.
- **MongoDB Atlas M0**: 512 MB, more than enough.
- **Render free**: sleeps when idle (see above). Nothing to clean up after grading; you can delete the service from the dashboard if you want.

---

## 4. 🎤 Suggested 5-minute demo for the professor

1. **Architecture (1 min):** show the diagram above. QStash decouples producers from processing and retries; Render runs the container; MongoDB Atlas is a managed database.
2. **Live stream (1 min):** run the simulator and point to the dashboard as readings and alerts appear.
3. **Key requirement (2 min):** run `--duplicate-demo --repeat 3`. Then show:
   - three "published" lines in the terminal, each with a different QStash message ID;
   - **one** alert in Atlas, with `duplicates_ignored = 2`;
   - the few lines of code using `insert_one()` + `DuplicateKeyError`.
4. **Robustness (1 min):** explain at-least-once delivery, retries on 500, poison messages acknowledged, signed pushes (JWT + body hash), and run `pytest`.

### Likely questions
- **Why not deduplicate on the QStash message ID?** A republished event gets a new message ID. Only `event_id` identifies the real-world event.
- **What if two duplicates arrive at the same time?** The unique `_id` index makes `insert_one()` atomic, so exactly one succeeds.
- **QStash has a deduplication header, why not use it?** It only works within a time window and relies on the producer sending it. Idempotency in the consumer covers every case, forever.
- **How does it scale?** The queue buffers bursts and retries; the web service can be scaled to more instances (paid plans) without code changes, because the database guarantees uniqueness.

---

## 5. Project structure
```
sensor-anomaly/
├── service/                 # web service (Docker)
│   ├── main.py              # push endpoint, signature check, anomaly detection, idempotent alerts, API
│   ├── templates/index.html # live dashboard (auto-refresh every 3 s)
│   ├── requirements.txt
│   └── Dockerfile
├── simulator/
│   ├── simulator.py         # publishes readings, spikes and duplicates through QStash
│   └── requirements.txt
├── scripts/
│   └── demo_duplicate.sh    # idempotency proof with curl only
├── tests/test_service.py    # 14 unit tests (in-memory MongoDB)
├── render.yaml              # Render Blueprint (one-click deploy)
├── docker-compose.yml       # run everything locally
└── .env.example             # settings for the simulator / demo script
```

### Service endpoints
| Method | Path | Description |
|---|---|---|
| POST | `/ingest` | QStash push endpoint (signature protected) |
| GET | `/` | Live dashboard |
| GET | `/api/summary` | Counts, latest readings and alerts (JSON) |
| GET | `/api/alerts/<event_id>` | One alert (404 if none) |
| GET | `/healthz` | Health check |

### Configuration (Render environment variables)
| Variable | Default | Meaning |
|---|---|---|
| `MONGODB_URI` | `mongodb://localhost:27017` | Atlas connection string |
| `MONGODB_DB` | `sensors` | Database name |
| `TEMP_THRESHOLD` | `30` | Alert threshold in °C |
| `CRITICAL_MARGIN` | `10` | Degrees above the threshold that count as CRITICAL |
| `VERIFY_PUSH_AUTH` | `true` (in render.yaml) | Verify the QStash signature |
| `QSTASH_CURRENT_SIGNING_KEY`, `QSTASH_NEXT_SIGNING_KEY` | none | Keys used to verify the signature |
| `PUBLIC_INGEST_URL` | none (optional) | If set, the token must be for exactly this URL, e.g. `https://…onrender.com/ingest` |

Change the threshold: Render → your service → **Environment** → edit `TEMP_THRESHOLD` → Save (it restarts automatically).

---

## 6. Troubleshooting
| Problem | Fix |
|---|---|
| Simulator: `401` or `403` from QStash | Wrong `QSTASH_TOKEN`, or your account uses a regional QStash URL: copy it from the console into `QSTASH_URL` |
| Simulator: `400` from QStash about the destination | `SERVICE_URL` must be the full `https://…onrender.com` URL |
| Dashboard empty but the simulator sent data | Check **Upstash → QStash → Logs** and **Render → Logs**. A `401` means the signing keys on Render are wrong |
| Render logs show `ServerSelectionTimeoutError` | Atlas **Network Access** must allow `0.0.0.0/0`, and check the password in `MONGODB_URI` |
| `bad auth : authentication failed` | Wrong user/password in `MONGODB_URI` (special characters in the password must be URL-encoded) |
| First request is very slow | Render free tier was asleep; wait ~1 minute |
| You want to see raw data | Atlas → Browse Collections → `sensors` → `readings` / `alerts` |


## 👥 Team

| | |
| --- | --- |
| 🎓 **Supervisors** | Prof. Ayoub Ellahyani |
| 🧑‍💻 **Team** | Hamza Labbaalli · Abdelouahed Idboubrik · Yassine Maarouf · Soumaya Iddaha |
| 🧪 **Lab** | NAJZ Dev - Hamza Labbaalli Lab |
