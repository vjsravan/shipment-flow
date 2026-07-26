#!/usr/bin/env bash
# Drives representative traffic through a running stack so the Grafana dashboard has
# something to show. The mix is deliberate: mostly clean shipments, some high-value ones
# that get held, and a few seeded failures so the retry and dead-letter paths are
# actually exercised rather than merely present.
#
# Usage:  ./load-test.sh [BASE_URL] [COUNT]

set -euo pipefail
BASE="${1:-http://localhost:8080}"
COUNT="${2:-40}"

if ! curl -sf "${BASE}/actuator/health" >/dev/null; then
  echo "app not reachable at ${BASE} — run: docker compose up --build" >&2
  exit 1
fi

post() {
  curl -sf -X POST "${BASE}/api/shipments" \
    -H 'Content-Type: application/json' \
    -d "{\"awb\":\"$1\",\"origin\":\"$2\",\"destination\":\"$3\",\"declaredValue\":$4,\"currency\":\"USD\"}" \
    >/dev/null 2>&1 || true
}

ORIGINS=(LHR DXB YYZ FRA SIN)
DESTS=(JFK ORD LAX ATL SFO)

echo "→ sending ${COUNT} shipments to ${BASE}"
for ((i = 1; i <= COUNT; i++)); do
  o=${ORIGINS[$((RANDOM % 5))]}; d=${DESTS[$((RANDOM % 5))]}
  case $((i % 10)) in
    7) post "FAIL-$(printf '%04d' "$i")"   "$o" "$d" 120.00 ;;   # retryable → DLT
    9) post "POISON-$(printf '%04d' "$i")" "$o" "$d" 120.00 ;;   # permanent → DLT
    3|6) post "AWB-125-$(printf '%04d' "$i")" "$o" "$d" 7500.00 ;; # high value → HELD
    *) post "AWB-125-$(printf '%04d' "$i")" "$o" "$d" 250.00 ;;    # → RELEASED
  esac
  [ $((i % 10)) -eq 0 ] && echo "  ${i}/${COUNT}"
done

echo
echo "→ waiting for the consumer to drain"
sleep 12

echo
echo "→ outcome"
curl -sf "${BASE}/api/shipments" | python3 -c '
import json,sys
from collections import Counter
rows = json.load(sys.stdin)
counts = Counter(r["status"] for r in rows)
for status, n in sorted(counts.items()):
    print(f"  {status:<10} {n}")
print(f"  {\"TOTAL\":<10} {len(rows)}")
'
echo
echo "→ dead letters"
curl -sf "${BASE}/api/shipments/dead-letters" | python3 -c '
import json,sys
rows = json.load(sys.stdin)
print(f"  {len(rows)} event(s) exhausted retries")
for r in rows[:6]:
    print(f"    {r[\"awb\"]:<18} {str(r[\"reason\"])[:60]}")
'
echo
echo "  Grafana:    http://localhost:3000/d/shipment-flow"
echo "  Prometheus: http://localhost:9090"
echo "  Metrics:    ${BASE}/actuator/prometheus"
