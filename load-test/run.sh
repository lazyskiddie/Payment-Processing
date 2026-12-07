#!/usr/bin/env bash
# Runs the k6 load test, waits for the consumer to drain, then checks the database for inconsistencies.
# Prerequisites: docker compose up -d ; the app running ; k6 installed. Run from the project root:  ./load-test/run.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
DB_USER="${DB_USER:-payment_user}"

mkdir -p load-test/results
k6 run -e BASE_URL="$BASE_URL" load-test/k6-payment-load.js

echo
echo "Waiting 20s for the Kafka consumer to drain the backlog..."
sleep 20

echo
echo "=== Database consistency checks (load-test/verify.sql) ==="
docker exec -i payment_db psql -U "$DB_USER" -d payment_db < load-test/verify.sql

echo
echo "Results table: load-test/results/summary.md"
