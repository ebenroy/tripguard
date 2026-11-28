#!/usr/bin/env sh
# Run inside the Condense editor terminal:  sh /tmp/tg/python-runner/prepare.sh
# Copies the 5 Python apps + this Dockerfile into the Condense app workspace.
set -e
W=/home/condense/workspace
SRC=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$W/apps"
for a in tg-signal-guard tg-dtc-baseline tg-wear-estimator tg-trip-engine tg-dispatcher; do
  rm -rf "$W/apps/$a"; mkdir -p "$W/apps/$a"
  cp "$SRC/apps/$a"/*.py "$W/apps/$a/"
done
cp "$SRC/python-runner/Dockerfile" "$SRC/python-runner/requirements.txt" "$W/"
ls -R "$W" | head -40
python3 -m py_compile "$W"/apps/*/*.py && echo "ALL PYTHON OK"
