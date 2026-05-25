#!/bin/bash
# Test the core courier system end-to-end flow
# Usage: ./test.sh

BASE_URL="http://localhost:8081"

echo "=== Core Courier System - E2E Test ==="
echo ""

# Send pickup requests
for i in $(seq 1 5); do
  PACKAGE_ID="PKG-$(date +%s)-$i"
  WEIGHT=$(echo "scale=1; $((RANDOM % 40 + 1))" | bc)
  PRIORITY=$([ $((i % 2)) -eq 0 ] && echo "express" || echo "regular")

  echo "[$i] Sending pickup request: $PACKAGE_ID (${WEIGHT}kg, $PRIORITY)"

  RESPONSE=$(curl -s -X POST "$BASE_URL/pickup" \
    -H "Content-Type: application/json" \
    -d "{
      \"package_id\": \"$PACKAGE_ID\",
      \"sender_address\": \"Jl. Sudirman No. $i, Jakarta\",
      \"weight_kg\": $WEIGHT,
      \"priority\": \"$PRIORITY\",
      \"courier_id\": \"CRR-$(printf '%03d' $i)\"
    }")

  echo "    Response: $RESPONSE"
  echo ""
  sleep 0.5
done

echo "=== Requests sent ==="
echo ""
echo "View traces:  http://localhost:3000/explore (Tempo datasource)"
echo "View metrics: http://localhost:3000/explore (Prometheus datasource)"
echo ""
echo "Sample PromQL queries:"
echo "  - courier.pickup.duration histogram:  histogram_quantile(0.95, sum(rate(courier_pickup_duration_seconds_bucket[5m])) by (le))"
echo "  - courier.delivery.success counter:   sum(rate(courier_delivery_success_total[5m]))"
echo "  - courier.packages.in_transit gauge:   courier_packages_in_transit"
echo "  - courier.delivery.sla_breaches:       sum(courier_delivery_sla_breaches_total) by (courier_priority)"
