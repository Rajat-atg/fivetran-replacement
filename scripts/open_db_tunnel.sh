#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID="atg-event-streaming-platform"
ZONE="asia-south1-a"
BASTION="sql-bastion"

SQL_PRIVATE_IP="$(gcloud sql instances describe atg-eve-str-pg-control-plane-db \
  --project="$PROJECT_ID" --format="value(ipAddresses[0].ipAddress)")"

echo "Opening IAP tunnel → $SQL_PRIVATE_IP:5432 on localhost:5433"
echo "(Port 5433 avoids conflict with source RDS tunnel on 5434 and local PG on 5432)"
echo "Press Ctrl+C to close."

gcloud compute ssh "$BASTION" \
  --project="$PROJECT_ID" \
  --zone="$ZONE" \
  --tunnel-through-iap \
  -- -L 5433:"$SQL_PRIVATE_IP":5432 -N