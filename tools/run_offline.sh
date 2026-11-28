#!/usr/bin/env bash
# Run the whole TripGuard pipeline on a laptop with no Kafka, as a closed loop:
#   simulator | signal-guard | dtc-baseline | wear-estimator | trip-engine | dispatcher  > out
# Commands written by the engine/dispatcher are appended to a file the simulator polls each tick.
# Usage: tools/run_offline.sh OUT.jsonl [TICKS] [TICK_MS] [ACT_ON_DECISIONS]
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${1:-out.jsonl}; TICKS=${2:-700}; TMS=${3:-40}; ACT=${4:-1}
CMD="${OUT%.jsonl}.commands.jsonl"; : > "$CMD"
export LOCAL_DRY_RUN=1 PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 ACT_ON_DECISIONS=$ACT
CMDABS="$(cd "$(dirname "$CMD")" && pwd)/$(basename "$CMD")"
(cd apps/tg-simulator && COMMANDS_FILE="$CMDABS" TICK_MS=$TMS MAX_TICKS=$TICKS node index.js 2>/dev/null) \
 | python apps/tg-signal-guard/app.py 2>/dev/null \
 | python apps/tg-dtc-baseline/app.py 2>/dev/null \
 | python apps/tg-wear-estimator/app.py 2>/dev/null \
 | python apps/tg-trip-engine/app.py 2>/dev/null \
 | python apps/tg-dispatcher/app.py 2>"${OUT%.jsonl}.dispatcher.log" \
 | tee "$OUT" | grep --line-buffered '"topic": "owlcoders_commands"' >> "$CMD" || true
echo "done: $OUT ($(wc -l < "$OUT") lines), commands: $(wc -l < "$CMD")"
