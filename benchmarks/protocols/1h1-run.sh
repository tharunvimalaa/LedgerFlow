#!/bin/zsh
# Sequential LedgerBench trials, as used for Stage 1H.1 (docs/benchmark-report-1h1.md).
#
#   caffeinate -i -s benchmarks/protocols/1h1-run.sh <logfile> "<label> <events> <rate> <warmup> <duration> <kind> [extra args]" ...
#   benchmarks/protocols/1h1-run.sh --preflight        # run the checks only, print each result, start nothing
#
# Before every trial it refuses (exit 3, nothing started) unless:
#   - the working tree is clean, so the result records an exact commit;
#   - no benchmark container AND no benchmark volume exists: docker is queried directly, by the harness label
#     `ledgerflow.bench.run` and by the name prefix `ledgerflow-bench-`, and `ledgerbench resources` must agree. If any
#     inspection command fails, the check fails: an unknown state is never treated as clean;
#   - the Mac is on AC power with Low Power Mode off.
# It records the power state, runs one `python3 -m ledgerbench run` and waits 20 s. Trials never overlap, and nothing else
# is started. Wrap the whole call in `caffeinate -i -s` so the host cannot idle-sleep during or between trials.
set -u
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
REPO=${0:A:h:h:h}
LABEL=ledgerflow.bench.run
PREFIX=ledgerflow-bench-

# Prints the problem and returns 1 if leftovers exist or cannot be ruled out.
check_no_leftovers() {
  local out
  out=$(docker ps -a --filter "label=$LABEL" --format '{{.Names}}' 2>&1) || { echo "container inspection by label failed: $out"; return 1; }
  [[ -z "$out" ]] || { echo "leftover benchmark containers (label): ${out//$'\n'/ }"; return 1; }
  out=$(docker ps -a --filter "name=^$PREFIX" --format '{{.Names}}' 2>&1) || { echo "container inspection by name failed: $out"; return 1; }
  [[ -z "$out" ]] || { echo "leftover benchmark containers (name): ${out//$'\n'/ }"; return 1; }
  out=$(docker volume ls --filter "label=$LABEL" --format '{{.Name}}' 2>&1) || { echo "volume inspection by label failed: $out"; return 1; }
  [[ -z "$out" ]] || { echo "leftover benchmark volumes (label): ${out//$'\n'/ }"; return 1; }
  out=$(docker volume ls --format '{{.Name}}' 2>&1) || { echo "volume inspection failed: $out"; return 1; }
  out=$(print -r -- "$out" | grep "^$PREFIX")
  [[ -z "$out" ]] || { echo "leftover benchmark volumes (name): ${out//$'\n'/ }"; return 1; }
  out=$(cd $REPO/benchmarks && python3 -m ledgerbench resources 2>&1) || { echo "ledgerbench resources failed: $out"; return 1; }
  [[ "$out" == $'containers: none\nvolumes: none' ]] || { echo "ledgerbench resources reports: ${out//$'\n'/; }"; return 1; }
  return 0
}

check_clean_tree() {
  local out
  out=$(git -C $REPO status --porcelain 2>&1) || { echo "git status failed: $out"; return 1; }
  [[ -z "$out" ]] || { echo "working tree is dirty"; return 1; }
}

check_power() {
  local batt mode
  batt=$(pmset -g batt 2>&1) || { echo "pmset -g batt failed"; return 1; }
  mode=$(pmset -g 2>&1) || { echo "pmset -g failed"; return 1; }
  print -r -- "$batt" | grep -q "AC Power" || { echo "not on AC power"; return 1; }
  print -r -- "$mode" | grep -qE "lowpowermode +0" || { echo "Low Power Mode is not off"; return 1; }
}

if [[ "${1:-}" == "--preflight" ]]; then
  rc=0
  for c in check_clean_tree check_no_leftovers check_power; do
    if msg=$($c); then echo "ok   $c"; else echo "FAIL $c: $msg"; rc=3; fi
  done
  exit $rc
fi

LOG=$1; shift
cd $REPO/benchmarks
for spec in "$@"; do
  set -- ${=spec}
  label=$1 events=$2 rate=$3 warmup=$4 duration=$5 kind=$6; shift 6; extra=("$@")
  for c in check_clean_tree check_no_leftovers check_power; do
    if ! msg=$($c); then echo "ABORT before $label: $c: $msg" >>$LOG; exit 3; fi
  done
  echo "=== power: $(pmset -g batt | tr '\n' ' ')" >>$LOG
  echo "=== $(date -u +%FT%TZ) START $label events=$events rate=$rate warmup=$warmup duration=$duration kind=$kind extra=${extra[*]} load=$(sysctl -n vm.loadavg)" >>$LOG
  caffeinate -i -s python3 -m ledgerbench run --events $events --rate $rate --warmup $warmup --duration $duration \
      --label $label --kind $kind "${extra[@]}" >>$LOG 2>&1
  echo "=== $(date -u +%FT%TZ) END $label exit=$?" >>$LOG
  sleep 20   # let the host settle between trials
done
echo "=== ALL DONE" >>$LOG
