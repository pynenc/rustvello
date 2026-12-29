#!/usr/bin/env bash
# restart_mac_jobs.sh RUN ATTEMPT [--dry-run]
# Restart a workflow run when its only trouble is jobs that got no machine.
set -euo pipefail

run=$1 attempt=$2 mode=${3:-}
api="repos/${GITHUB_REPOSITORY:-pynenc/rustvello}"

bad=$(gh api --paginate "$api/actions/runs/$run/attempts/$attempt/jobs?per_page=100" \
  --jq '.jobs[] | select(.conclusion | IN("success", "skipped", "neutral") | not) | "\(.id) \(.conclusion) \(.name)"')
[ -n "$bad" ] || { echo "No job to restart."; exit 0; }

while read -r id conclusion name; do
  # Someone, or a newer push, can also cancel a job: only this message counts.
  if [ "$conclusion" != cancelled ] ||
    ! gh api "$api/check-runs/$id/annotations" --jq '.[].message' | grep -q "not acquired by Runner"; then
    echo "Not restarted: '$name' ended as $conclusion."
    exit 0
  fi
  echo "No machine for '$name'."
done <<< "$bad"

# Restarting an old run would cancel the newer one of the same branch.
read -r workflow branch event < <(gh api "$api/actions/runs/$run" --jq '"\(.workflow_id) \(.head_branch) \(.event)"')
newest=$(gh api -X GET "$api/actions/workflows/$workflow/runs" -f branch="$branch" -f event="$event" -f per_page=1 \
  --jq '.workflow_runs[0].id')
if [ "$newest" != "$run" ]; then
  echo "Not restarted: run $newest is newer."
  exit 0
fi

if [ "$mode" = --dry-run ]; then
  echo "Would restart run $run."
else
  gh run rerun "$run" --failed --repo "${api#repos/}"
fi
