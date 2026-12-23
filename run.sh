#!/bin/bash
# Deploys the trial bundle to the workspace behind a CLI profile, starts the run and waits until
# the driver is up, or says why it could not start.
#   examples/trial_run/run.sh <cli-profile> [node-type] [minutes]
set -euo pipefail

profile=${1:?usage: run.sh <cli-profile> [node-type] [minutes]}
node_type=${2:-Standard_E2ds_v6}
minutes=${3:-70}
cd "$(dirname "$0")/../.."

json() { python3 -c "import sys, json; d = json.load(sys.stdin); $1"; }

catalog=$(databricks catalogs list --profile "$profile" -o json \
  | json 'print(next(c["name"] for c in d if c["name"] not in ("system", "samples", "hive_metastore") and not c["name"].startswith("__")))')

if ! databricks clusters list-node-types --profile "$profile" -o json \
  | json "sys.exit(0 if any(n['node_type_id'] == '$node_type' for n in d['node_types']) else 1)"; then
  echo "$node_type is not offered in this workspace. 4-vCPU and smaller sizes it offers:"
  databricks clusters list-node-types --profile "$profile" -o json \
    | json 'print(" ".join(sorted(n["node_type_id"] for n in d["node_types"] if n["num_cores"] <= 4 and n["memory_mb"] >= 8192)))'
  exit 1
fi

# Bundle state is kept per target, not per workspace: drop it when the profile now points elsewhere.
host=$(databricks auth env --profile "$profile" | json 'print(d.get("env", d)["DATABRICKS_HOST"])')
state=.databricks/bundle/trial
if [[ -f $state/.host && $(cat "$state/.host") != "$host" ]]; then rm -rf "$state"; fi

vars=(--var "catalog=$catalog" --var "node_type=$node_type" --var "load_minutes=$minutes")
echo "workspace $host, catalog $catalog, node $node_type, $minutes min"
databricks bundle deploy --profile "$profile" "${vars[@]}"
mkdir -p "$state" && echo "$host" > "$state/.host"
databricks bundle run memprobe_trial --profile "$profile" "${vars[@]}" --no-wait

run_id=$(databricks jobs list-runs --profile "$profile" --limit 1 -o json | json 'print((d if isinstance(d, list) else d["runs"])[0]["run_id"])')
echo "waiting for the driver (run $run_id) ..."
while true; do
  read -r task_state cluster < <(databricks jobs get-run "$run_id" --profile "$profile" -o json \
    | json 't = next(t for t in d["tasks"] if t["task_key"] == "load"); print(t["state"]["life_cycle_state"], t.get("cluster_instance", {}).get("cluster_id", "-"))')
  if [[ $task_state == RUNNING ]]; then
    echo "driver up on cluster $cluster; the check task reports PASS/FAIL after about $((minutes + 10)) min."
    exit 0
  fi
  if [[ $task_state != PENDING ]]; then
    echo "run ended early: $task_state"; exit 1
  fi
  if [[ $cluster != - ]]; then
    # Azure trial and new subscriptions are often barred from VM sizes in busy regions; the error shows up here.
    failure=$(databricks clusters events "$cluster" --profile "$profile" -o json \
      | json 'e = (d if isinstance(d, list) else d.get("events", [])); f = [x for x in e if x["type"] in ("ADD_NODES_FAILED", "TERMINATING")]; print(f[0]["details"].get("reason", {}).get("code", "") if f else "")')
    if [[ -n $failure ]]; then
      databricks jobs cancel-run "$run_id" --profile "$profile" --no-wait > /dev/null
      echo "cluster could not start: $failure. Try another node type, or a workspace in another region;"
      echo "'az vm list-skus --location <region>' shows which sizes your subscription may use there."
      exit 1
    fi
  fi
  sleep 30
done
