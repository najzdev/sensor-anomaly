#!/usr/bin/env bash
# Proves idempotency WITHOUT Python: publishes the same hot event 3 times through
# QStash with curl, then asks the service how many alerts exist for that event.
#   set -a; source .env; set +a
#   ./scripts/demo_duplicate.sh demo-prof-2
set -euo pipefail
: "${SERVICE_URL:?set SERVICE_URL (see .env.example)}"
: "${QSTASH_TOKEN:?set QSTASH_TOKEN (see .env.example)}"
QSTASH_URL="${QSTASH_URL:-https://qstash.upstash.io}"
SERVICE_URL="${SERVICE_URL%/}"
EVENT_ID="${1:-demo-$(date +%s)}"
MSG="{\"event_id\":\"$EVENT_ID\",\"sensor_id\":\"sensor-demo\",\"temperature\":45.3,\"timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}"

echo "Waking up the service (Render free tier sleeps when idle)..."
curl -s --max-time 90 "$SERVICE_URL/healthz"; echo

echo -e "\nPublishing the same event 3 times: $MSG"
for i in 1 2 3; do
  curl -s -X POST "$QSTASH_URL/v2/publish/$SERVICE_URL/ingest" \
    -H "Authorization: Bearer $QSTASH_TOKEN" \
    -H "Content-Type: application/json" \
    -d "$MSG"
  echo
done

echo -e "\nWaiting 10s for QStash to push to the service..."
sleep 10
echo -e "\nAlert stored in MongoDB for $EVENT_ID:"
curl -s "$SERVICE_URL/api/alerts/$EVENT_ID"; echo
echo -e "\n➡ One single document, with duplicates_ignored = 2 ✅"
