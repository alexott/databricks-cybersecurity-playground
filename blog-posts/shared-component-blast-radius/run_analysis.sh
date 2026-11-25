#!/usr/bin/env bash
# Import both analysis notebooks into the workspace, run them on an existing classic
# cluster with GraphFrames, and save their JSON outputs next to this script.
#
# Usage:
#   CATALOG=<catalog> SCHEMA=<schema> CLUSTER_ID=<cluster id> PROFILE=<profile> \
#     WS_DIR=/Workspace/Users/<you>/shared-component-blast-radius ./run_analysis.sh
set -euo pipefail
: "${CATALOG:?set CATALOG to the catalog of the vuln-info-ingest tables}"
: "${SCHEMA:?set SCHEMA to the schema of the vuln-info-ingest tables}"
: "${WS_DIR:?set WS_DIR to a workspace folder for the notebooks}"
: "${CLUSTER_ID:?set CLUSTER_ID to a classic cluster with GraphFrames}"
PROFILE=${PROFILE:-DEFAULT}
HERE=$(cd "$(dirname "$0")" && pwd)

databricks workspace mkdirs "$WS_DIR" --profile "$PROFILE"
for name in cooccurrence_graph osv_cross_ecosystem; do
  databricks workspace import "$WS_DIR/$name" --file "$HERE/$name.py" \
    --language PYTHON --format SOURCE --overwrite --profile "$PROFILE"
done

run_notebook() {
  local name=$1
  local result=$2
  local run task
  echo "running $name ..."
  run=$(databricks jobs submit --profile "$PROFILE" -o json --timeout 60m --json "{
      \"run_name\": \"$name\",
      \"tasks\": [{\"task_key\": \"analysis\", \"existing_cluster_id\": \"$CLUSTER_ID\",
        \"notebook_task\": {
        \"notebook_path\": \"$WS_DIR/$name\",
        \"base_parameters\": {\"catalog\": \"$CATALOG\", \"schema\": \"$SCHEMA\"}}}]}")
  task=$(echo "$run" | python3 -c \
    "import json,sys; d=json.load(sys.stdin); print(d['tasks'][0]['run_id'])")
  databricks jobs get-run-output "$task" --profile "$PROFILE" -o json | python3 -c "
import json, sys
d = json.load(sys.stdin)
if d.get('error'):
    sys.exit(d['error'] + '\n' + d.get('error_trace', '')[-3000:])
r = json.loads(d['notebook_output']['result'])
json.dump(r, open('$HERE/$result', 'w'), indent=1, sort_keys=True)
print('saved $result')"
}

run_notebook cooccurrence_graph ghsa_results.json
run_notebook osv_cross_ecosystem osv_results.json
