#!/usr/bin/env bash
# Run a local PySpark notebook (.py in Databricks source format) on Databricks serverless.
# Imports it, submits a one-off job run, polls to completion, prints the exit() result.
# Usage: dbjob.sh <local_file.py> <job_name>
set -euo pipefail
LOCAL="$1"; NAME="$2"
: "${DATABRICKS_USER:?set DATABRICKS_USER to your Databricks workspace user, e.g. you@example.com}"
USER_DIR="/Users/${DATABRICKS_USER}"
WS_PATH="${USER_DIR}/${NAME}"

databricks workspace import "$WS_PATH" --language PYTHON --format SOURCE --file "$LOCAL" --overwrite >/dev/null 2>&1

RUN_ID=$(databricks jobs submit --no-wait --json "{
  \"run_name\": \"${NAME}\",
  \"tasks\": [{\"task_key\": \"t\", \"notebook_task\": {\"notebook_path\": \"${WS_PATH}\"}}]
}" 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["run_id"])')

printf 'run %s ' "$RUN_ID"
while true; do
  R=$(databricks jobs get-run "$RUN_ID" 2>/dev/null)
  STATE=$(printf '%s' "$R" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])')
  case "$STATE" in
    TERMINATED|INTERNAL_ERROR) break ;;
  esac
  printf '.'; sleep 6
done

printf '%s' "$R" | python3 -c '
import json,sys
d=json.load(sys.stdin)
term=d["status"].get("termination_details",{})
print(" ->", term.get("code","?"))
if term.get("message"): print("msg:", term["message"])
'
# exit() result (if the notebook returned one) or the error.
TRID=$(printf '%s' "$R" | python3 -c 'import json,sys; print(json.load(sys.stdin)["tasks"][0]["run_id"])')
databricks jobs get-run-output "$TRID" 2>/dev/null | python3 -c '
import json,sys
d=json.load(sys.stdin)
r=d.get("notebook_output",{}).get("result")
if r: print("RESULT:", r)
e=d.get("error")
if e: print("ERROR:", e);
tr=d.get("error_trace")
if tr: print(tr[-1500:])
'
