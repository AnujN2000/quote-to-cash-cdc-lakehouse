#!/usr/bin/env bash
# Run one SQL statement on the Databricks SQL warehouse and print the result.
# Usage: dbsql.sh "<SQL>"
set -euo pipefail
: "${DATABRICKS_WAREHOUSE_ID:?set DATABRICKS_WAREHOUSE_ID to your serverless SQL warehouse id}"
WAREHOUSE_ID="${DATABRICKS_WAREHOUSE_ID}"
SQL="$1"

# Submit the statement (wait up to 50s inline; warehouse auto-starts).
RESP=$(databricks api post /api/2.0/sql/statements --json "{
  \"warehouse_id\": \"${WAREHOUSE_ID}\",
  \"statement\": $(printf '%s' "$SQL" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))'),
  \"wait_timeout\": \"50s\",
  \"on_wait_timeout\": \"CONTINUE\"
}")

STATE=$(printf '%s' "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])')
SID=$(printf '%s' "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["statement_id"])')

# Poll until terminal.
while [ "$STATE" = "PENDING" ] || [ "$STATE" = "RUNNING" ]; do
  sleep 3
  RESP=$(databricks api get /api/2.0/sql/statements/${SID})
  STATE=$(printf '%s' "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])')
done

echo "STATE: $STATE"
# Print result rows if any, else any error message.
printf '%s' "$RESP" | python3 -c '
import json,sys
r=json.load(sys.stdin)
st=r["status"]["state"]
if st!="SUCCEEDED":
    print(json.dumps(r["status"].get("error",{}), indent=2)); sys.exit(0)
res=r.get("result",{})
cols=[c["name"] for c in r.get("manifest",{}).get("schema",{}).get("columns",[])]
if cols: print(" | ".join(cols))
for row in res.get("data_array",[]) or []:
    print(" | ".join("NULL" if v is None else str(v) for v in row))
'
