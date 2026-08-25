#!/usr/bin/env sh
set -eu

TLA2TOOLS_JAR=${TLA2TOOLS_JAR:-/tmp/tlaplus-tools/tla2tools.jar}

if [ ! -r "$TLA2TOOLS_JAR" ]; then
  echo "Set TLA2TOOLS_JAR to the absolute path of tla2tools.jar." >&2
  exit 1
fi

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$SCRIPT_DIR"

java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkSafety.cfg -workers 2 WorkerFramework.tla

java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkProgress.cfg -workers 2 WorkerFramework.tla

java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkStress.cfg -workers 2 WorkerFramework.tla
