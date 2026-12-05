#!/bin/sh
# Long runs of every property with several seeds (STARTUP.md §4).
# Usage: sh long-run.sh > long-run.log 2>&1
CARGO="$USERPROFILE/.cargo/bin/cargo.exe"
export EPHYRA_FAILURES=5
for seed in 11 22; do
  for spec in "model:1500" "txn_model:1200" "bank:500" "protocol:2000"; do
    t=${spec%%:*}; n=${spec##*:}
    echo "=== $t seed=$seed tests=$n $(date +%T)"
    EPHYRA_SEED=$seed EPHYRA_TESTS=$n "$CARGO" test --release --test "$t" -- --skip unquoted 2>&1 \
      | grep -E "^test |ephyra: |counterexample:|reproduce:|signature|panicked at|left:|right:|step |test result" | head -60
  done
done
echo "=== done $(date +%T)"
