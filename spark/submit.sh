#!/usr/bin/env bash
# Run a Rumor Radar job with spark-submit (outside sbt), from the repo root:
#   bash spark/submit.sh build                                  # once (and after code changes): jar + dependency list
#   bash spark/submit.sh rumorradar.RunAll alertAccounts=50      # then any main class + key=value options
# Needs SPARK_HOME (Spark 3.4.1). Extra jars (Kafka source, MongoDB connector) are taken from sbt's classpath,
# skipping the ones Spark already ships in $SPARK_HOME/jars.
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"; cd "$REPO"
: "${SPARK_HOME:?set SPARK_HOME to your Spark 3.4.1 folder}"
JAR=spark/target/scala-2.12/rumor-radar_2.12-0.1.0.jar
DEPS=spark/target/submit-deps.txt

if [ "${1:-}" = "build" ] || [ ! -f "$JAR" ] || [ ! -f "$DEPS" ]; then
  # last output line = the classpath (';'-separated on Windows)
  (cd spark && sbt -batch package "export Runtime / fullClasspath") | tail -1 | tr ';' '\n' | grep '\.jar$' > "$DEPS.all"
  ls "$SPARK_HOME/jars" > spark/target/spark-jars.txt
  while read -r j; do
    b="$(basename "${j//\\//}")"; grep -qxF "$b" spark/target/spark-jars.txt || echo "$j"
  done < "$DEPS.all" | grep -v 'rumor-radar' > "$DEPS"
  echo "built $JAR, $(wc -l < "$DEPS") extra jars"
  [ "${1:-}" = "build" ] && exit 0
fi

CLASS="$1"; shift
SUBMIT="$SPARK_HOME/bin/spark-submit"; [ -f "$SUBMIT.cmd" ] && SUBMIT="$SUBMIT.cmd"
"$SUBMIT" --class "$CLASS" --master "local[*]" --driver-memory 2g \
  --driver-java-options "-Dlog4j.configurationFile=spark/src/main/resources/log4j2.properties" \
  --jars "$(paste -sd, "$DEPS")" "$JAR" "$@"
