#!/usr/bin/env bash
# Checks the model of the lease (README.md says what each check is).
#
#   spec/run.sh quick   typecheck, and simulate (Node only)
#   spec/run.sh         quick, then TLC: every property must hold, every
#                       witness must be reached, and every bug must be found
#   spec/run.sh deep    the larger instances alone, in TLC: over an hour
#
# QUINT is the quint command (default: quint), JOBS how many TLC runs go at
# once (default: 1), WORKERS the workers of each (default: 4), OUT the
# directory for TLC's logs (default: a new temporary one). TLC needs Java 17
# or later. It exits 0 only when every check came out as expected.
set -uo pipefail

spec=$(cd "$(dirname "$0")" && pwd)
read -r -a quint <<<"${QUINT:-quint}"
workers=${WORKERS:-4}
jobs=${JOBS:-1}
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

finish() {
  [ "$failures" -eq 0 ] && echo "ok: every check as expected" || echo "$failures failed"
  [ "$failures" -eq 0 ]
  exit
}

echo "== typecheck"
"${quint[@]}" typecheck "$spec/lease.qnt" || fail "typecheck"

echo "== simulation"
# sim <module> <invariant> <samples> <steps>
sim() {
  local log
  log=$(mktemp)
  echo "-- $1: $2, $3 runs of $4 steps"
  if "${quint[@]}" run --main "$1" --invariant "$2" --max-samples "$3" --max-steps "$4" "$spec/lease.qnt" >"$log" 2>&1; then
    grep -E '^\[ok\]' "$log"
  else
    cat "$log"
    fail "simulation of $1"
  fi
}
sim moves Safety 20000 60
sim failoverDeep Safety 20000 60
sim shorterDeep Safety 20000 60
sim pausedDeep Fenced 20000 60
sim wide Safety 10000 200

[ "${1:-}" = quick ] && finish

out=${OUT:-$(mktemp -d)}
mkdir -p "$out"
echo "{\"workers\": $workers}" >"$out/tlc.json"
echo "== TLC, $jobs at once of $workers workers, logs in $out"

# check <port> <module> <flag> <name> <words>: one run of TLC in a directory
# and with a server of its own, at the lowest priority, whose log must have
# the words. It prints one line, "ok" first or "FAIL".
check() {
  local port=$1 mod=$2 flag=$3 name=$4 words=$5 start=$SECONDS dir verdict=FAIL states
  dir=$out/$mod-$name
  mkdir -p "$dir"
  (cd "$dir" && JAVA_TOOL_OPTIONS="-Xmx${HEAP:-4g}" nice -n 19 "${quint[@]}" verify --backend tlc --main "$mod" \
    --server-endpoint "localhost:$port" --tlc-config "$out/tlc.json" --verbosity 3 \
    "$flag" "$name" "$spec/lease.qnt") >"$dir/log.txt" 2>&1
  grep -q "$words" "$dir/log.txt" && verdict=ok
  states=$(grep -Eo '[0-9,]+ distinct states found' "$dir/log.txt" | tail -1)
  echo "$verdict $mod $name: $words, ${states:-no states}, $((SECONDS - start)) s (log in $dir)"
}

port=8830
queue() {
  while [ "$(jobs -rp | wc -l)" -ge "$jobs" ]; do sleep 0.2; done
  port=$((port + 1))
  check "$port" "$@" >"$out/$1-$3.txt" &
}
# hold: TLC explores every state and finds none that breaks the invariant.
hold() { queue "$1" --invariant "$2" 'No error has been found'; }
# reach: TLC finds a state where the witness holds.
reach() { queue "$1" --observation "$2" "Observed $2"; }
# breaks: TLC finds a state that breaks the invariant.
breaks() { queue "$1" --invariant "$2" 'Invariant q_inv is violated'; }

rm -f "$out"/*.txt
# results waits for every run, and prints what became of each.
results() {
  wait
  for f in "$out"/*.txt; do
    cat "$f"
    grep -q '^ok ' "$f" || failures=$((failures + 1))
  done
  finish
}

if [ "${1:-}" = deep ]; then
  hold failoverDeep Safety
  hold shorterDeep Safety
  hold pausedDeep Fenced
  results
fi

hold failover Safety
hold shorter Safety
hold moves Safety
hold paused Fenced

breaks noGrace Exclusive
breaks fromAnswer Exclusive
breaks wholeLease Exclusive
breaks forgetsRunning Exclusive
breaks releasesHeld Exclusive
breaks lateAnswer Exclusive
breaks outOfOrder Exclusive
breaks heedsAny Exclusive
breaks believesAny Exclusive
breaks forgetsLease Exclusive
breaks sameEpoch Fenced

reach moves Moved
reach failover MovedAfter
reach failoverDeep OldAnswers
results
