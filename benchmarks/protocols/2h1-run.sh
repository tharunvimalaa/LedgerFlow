#!/bin/zsh
# Sequential, interleaved LedgerBench trials for Stage 2H.1 (docs/benchmark-protocol-2h1.md, ADR-0023).
#
#   caffeinate -i -s -d benchmarks/protocols/2h1-run.sh <logfile> "<label> <system> <replicas> <events> <rate> <warmup> <duration> <kind> [extra args]" ...
#   benchmarks/protocols/2h1-run.sh --preflight        # run the checks only, print each result, start nothing
#
# The trial ORDER is the order of the specs: the protocol document lists them interleaved (ABBA), so a slow drift of
# the host never favours one system. Before every trial it refuses (exit 3, nothing started) unless:
#   - the working tree is clean, so both systems of a pair run one exact commit;
#   - no benchmark container, volume or JVM exists: docker is queried directly by the harness label
#     `ledgerflow.bench.run` and by the name prefix `ledgerflow-bench-` (database AND Kafka resources), `ps` is queried
#     for JVMs running a trial's private jar copy, and `ledgerbench resources` must agree. If any inspection fails, the
#     check fails: an unknown state is never treated as clean;
#   - the Mac is on AC power with Low Power Mode off, and a sleep-prevention assertion is held (run under caffeinate).
# `ledgerbench run --kind benchmark` re-checks the host itself, records it at the start and the end of the trial and
# reads the power log for sleep or wake events during the trial (any one invalidates it). The runner records the power
# state, runs one trial and waits 30 s. Trials never overlap, and nothing else is started.
set -u
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
REPO=${0:A:h:h:h}
LABEL=ledgerflow.bench.run
PREFIX=ledgerflow-bench-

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
  out=$(ps -axo pid=,command= 2>&1) || { echo "process inspection failed"; return 1; }
  out=$(print -r -- "$out" | grep -E 'java .*/benchmarks/out/[0-9]{8}t[0-9]{6}-[0-9a-f]{4}/ledgerflow-(api|worker)\.jar')
  [[ -z "$out" ]] || { echo "leftover benchmark JVMs: ${out//$'\n'/; }"; return 1; }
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

check_sleep_prevented() {
  local out
  out=$(pmset -g assertions 2>&1) || { echo "pmset -g assertions failed"; return 1; }
  print -r -- "$out" | grep -qE "^ *PreventUserIdleSystemSleep +1" || { echo "no sleep-prevention assertion (run under caffeinate -i -s -d)"; return 1; }
}

CHECKS=(check_clean_tree check_no_leftovers check_power check_sleep_prevented)

if [[ "${1:-}" == "--preflight" ]]; then
  rc=0
  for c in $CHECKS; do
    if msg=$($c); then echo "ok   $c"; else echo "FAIL $c: $msg"; rc=3; fi
  done
  exit $rc
fi

LOG=$1; shift
cd $REPO/benchmarks
for spec in "$@"; do
  set -- ${=spec}
  label=$1 system=$2 replicas=$3 events=$4 rate=$5 warmup=$6 duration=$7 kind=$8; shift 8; extra=("$@")
  for c in $CHECKS; do
    if ! msg=$($c); then echo "ABORT before $label: $c: $msg" >>$LOG; exit 3; fi
  done
  echo "=== power: $(pmset -g batt | tr '\n' ' ') thermal: $(pmset -g therm | tr '\n' ' ')" >>$LOG
  echo "=== $(date -u +%FT%TZ) START $label system=$system replicas=$replicas events=$events rate=$rate warmup=$warmup duration=$duration kind=$kind extra=${extra[*]} load=$(sysctl -n vm.loadavg)" >>$LOG
  caffeinate -i -s python3 -m ledgerbench run --system $system --replicas $replicas --events $events --rate $rate \
      --warmup $warmup --duration $duration --label $label --kind $kind "${extra[@]}" >>$LOG 2>&1
  echo "=== $(date -u +%FT%TZ) END $label exit=$?" >>$LOG
  sleep 30   # let the host settle between trials
done
echo "=== ALL DONE" >>$LOG
