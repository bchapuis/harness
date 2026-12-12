#!/bin/bash
# Soak the seed sweeps on fresh seeds, on this machine (docs/simulation-testing.md).
#
# CI replays the same seeds every time; a soak takes a new seed base and runs
# every sweep and reproducibility sweep at SWARM_SCALE times its declared
# width, so each sweep keeps the share of the run its author gave it. Every
# failing seed is reported, with the corpus.txt line that keeps it.
#
#   scripts/soak-sweeps.sh                     # SWARM_SCALE=50, about 20 minutes on a laptop
#   SWARM_SCALE=1000 scripts/soak-sweeps.sh    # overnight
#   SWARM_SEED_BASE=<n> scripts/soak-sweeps.sh   # replay an earlier soak
#
# The time grows linearly with the scale, and the memory does not.
set -u
cd "$(dirname "$0")/.."

export SWARM_SCALE=${SWARM_SCALE:-50}
# A fresh stretch of seeds, a million wide, so that soaks rarely overlap.
export SWARM_SEED_BASE=${SWARM_SEED_BASE:-$(( $(od -An -N4 -tu4 /dev/urandom) % 1000000 * 1000000 ))}
export SWARM_CONTINUE=1

# Each crate's sweeps: files named *swarm.rs, and *determinism.rs for the
# reproducibility sweeps (the guide's naming rule, which a test enforces).
SUITES=(
  "actor-simulation"
  "entity --features sql"
  "workflow"
  "agent"
  "machine"
)

LOGS=target/soak/$SWARM_SEED_BASE
mkdir -p "$LOGS"
echo "▸ soak at ${SWARM_SCALE}x the declared widths, seed base $SWARM_SEED_BASE (logs in $LOGS)"

echo "▸ building"
for suite in "${SUITES[@]}"; do
  # shellcheck disable=SC2086 # the suite is a package and its flags
  cargo build -q --tests -p $suite || exit 1
done

failed=()
for suite in "${SUITES[@]}"; do
  crate=${suite%% *}
  targets=()
  for file in $(find crates -path "*/$crate/tests/*" \( -name '*swarm.rs' -o -name '*determinism.rs' \)); do
    targets+=(--test "$(basename "$file" .rs)")
  done
  start=$(date +%s)
  # shellcheck disable=SC2086
  cargo test -q -p $suite "${targets[@]}" --no-fail-fast > "$LOGS/$crate.log" 2>&1
  status=$?
  took=$(( $(date +%s) - start ))
  if [ $status -eq 0 ]; then
    echo "  ok      $crate (${took}s)"
  else
    echo "  FAILED  $crate (${took}s)"
    failed+=("$crate")
  fi
done

if [ ${#failed[@]} -eq 0 ]; then
  echo "▸ every sweep passed"
  exit 0
fi

echo
echo "▸ failing seeds (add the lines to crates/substrate/actor-simulation/corpus.txt):"
for crate in "${failed[@]}"; do
  # One failing seed reads `'<name>' failed at seed <n>`; several end in a
  # block of corpus lines. A sweep and its replay share a name: list it once.
  {
    grep -ohE "'[^']+' failed at seed [0-9]+" "$LOGS/$crate.log" \
      | sed -E "s/'([^']+)' failed at seed ([0-9]+)/\1 \2/"
    awk '/corpus.txt lines:/{on=1; next} on && NF==2 {print} on && NF!=2 {on=0}' "$LOGS/$crate.log"
  } | awk '!seen[$0]++ {print "    " $0}'
done
cat <<EOF

  The corpus lines replay on every run. To rerun the soak's own seeds for one file:
    SWARM_SEED_BASE=$SWARM_SEED_BASE SWARM_SCALE=$SWARM_SCALE cargo test -p <crate> --test <file>
  A failure without a seed (a build error, a test that is not a sweep) is in $LOGS.
EOF
exit 1
