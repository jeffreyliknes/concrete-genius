#!/usr/bin/env bash
set -euo pipefail

API="http://localhost:8080/hunter/domain_search_to_sheets"

# ---- configure these once ----
LIMIT=5
WS="CA_Leads"
STATE="CA"
BATCH="CA_2025_10_BULK_$(date +%F_%H%M)"
DOMAINS=${1:-domains.txt}
# --------------------------------

while IFS=$'\r\n' read -r d || [[ -n "${d:-}" ]]; do
  # skip blanks or commented lines
  [[ -z "${d// }" || "$d" =~ ^# ]] && continue

  echo "→ $d"
  resp=$(
    curl -sS -X POST "$API" \
      -H 'Content-Type: application/json' \
      -d "{\"domain\":\"$d\",\"limit\":$LIMIT,\"worksheet\":\"$WS\",\"state\":\"$STATE\",\"batch_name\":\"$BATCH\"}"
  )
  # show how many rows were appended (or an error message if any)
  echo "$resp" | jq -r '.appended // .detail // "ok"'

  sleep 1   # be polite to Hunter
done < "$DOMAINS"
