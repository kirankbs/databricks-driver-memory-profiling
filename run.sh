#!/bin/bash
# Deploys the bundle to the workspace behind a CLI profile, starts one job and waits until every
# driver in it is up, or says why one could not start.
#   ./run.sh <cli-profile> [job] [node-type]
#   job: memprobe_trial (default), case05, case07, ...; see databricks.yml and cases/*/job.yml
set -euo pipefail

profile=${1:?usage: run.sh <cli-profile> [job] [node-type]}
job=${2:-memprobe_trial}
node_type=${3:-Standard_E2ds_v6}
cd "$(dirname "$0")"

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

vars=(--var "catalog=$catalog" --var "node_type=$node_type")
echo "workspace $host, catalog $catalog, node $node_type, job $job"
databricks bundle deploy --profile "$profile" "${vars[@]}"
mkdir -p "$state" && echo "$host" > "$state/.host"
databricks bundle run "$job" --profile "$profile" "${vars[@]}" --no-wait

job_id=$(databricks bundle summary --profile "$profile" "${vars[@]}" -o json | json "print(d['resources']['jobs']['$job']['id'])")
run_id=$(databricks jobs list-runs --profile "$profile" --job-id "$job_id" --limit 1 -o json | json 'print((d if isinstance(d, list) else d["runs"])[0]["run_id"])')
echo "waiting for the drivers (run $run_id) ..."
while true; do
  # One line per first task on each cluster: task state, cluster id, task key.
  states=$(databricks jobs get-run "$run_id" --profile "$profile" -o json \
    | json 'print("\n".join(" ".join((t["state"]["life_cycle_state"], t.get("cluster_instance", {}).get("cluster_id", "-"), t["task_key"])) for t in d["tasks"] if not t.get("depends_on")))')
  if ! grep -qv '^RUNNING ' <<< "$states"; then
    echo "all drivers up:"; awk '{print "  " $3 " on " $2}' <<< "$states"
    echo "results: the run page in the Jobs UI, or the summary/check task output when the streams end."
    exit 0
  fi
  if grep -qvE '^(RUNNING|PENDING|QUEUED|BLOCKED) ' <<< "$states"; then
    echo "run ended early:"; echo "$states"; exit 1
  fi
  while read -r cluster; do
    # Azure trial and new subscriptions are often barred from VM sizes in busy regions; the error shows up here.
    failure=$(databricks clusters events "$cluster" --profile "$profile" -o json \
      | json 'e = (d if isinstance(d, list) else d.get("events", [])); f = [x for x in e if x["type"] in ("ADD_NODES_FAILED", "TERMINATING")]; print(f[0]["details"].get("reason", {}).get("code", "") if f else "")')
    if [[ -n $failure ]]; then
      databricks jobs cancel-run "$run_id" --profile "$profile" --no-wait > /dev/null
      echo "cluster $cluster could not start: $failure. Try another node type, or a workspace in another region;"
      echo "'az vm list-skus --location <region>' shows which sizes your subscription may use there,"
      echo "'az vm list-usage --location <region>' how many vCPUs you may run at once."
      exit 1
    fi
  done < <(awk '$2 != "-" {print $2}' <<< "$states")
  sleep 30
done
