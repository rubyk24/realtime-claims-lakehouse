#!/usr/bin/env bash
# Starts or stops one Kafka broker on localhost:9092. Uses Docker if it is there, and otherwise
# runs Kafka directly from .cache, so the project also works on a machine without Docker.
set -euo pipefail
cd "$(dirname "$0")/.."
VERSION=4.4.0
HOME_DIR=.cache/kafka/kafka_2.13-$VERSION
DATA=$PWD/.cache/kafka/data

use_docker() { command -v docker >/dev/null && docker info >/dev/null 2>&1; }

ready() { (echo >/dev/tcp/localhost/9092) >/dev/null 2>&1; }

case "${1:-}" in
  start)
    if ready; then echo "Kafka is already running"; exit 0; fi
    if use_docker; then docker compose up -d --wait; exit 0; fi
    if [ ! -d "$HOME_DIR" ]; then
      mkdir -p .cache/kafka
      name=kafka_2.13-$VERSION.tgz
      curl -fsSL -o ".cache/kafka/$name" "https://dlcdn.apache.org/kafka/$VERSION/$name"
      want=$(curl -fsSL "https://downloads.apache.org/kafka/$VERSION/$name.sha512" | tr -d ' \n' | sed 's/.*tgz://' | tr 'A-F' 'a-f')
      got=$(shasum -a 512 ".cache/kafka/$name" | cut -d' ' -f1)
      [ "$want" = "$got" ] || { echo "the Kafka download is damaged"; exit 1; }
      tar xzf ".cache/kafka/$name" -C .cache/kafka
    fi
    JAVA_HOME=$(.venv/bin/python -c 'from claimstream.session import find_java; print(find_java())' 2>/dev/null)
    export JAVA_HOME KAFKA_HEAP_OPTS="-Xmx512m" LOG_DIR=$PWD/.cache/kafka/logs
    rm -rf "$DATA"
    sed "s|^log.dirs=.*|log.dirs=$DATA|" "$HOME_DIR/config/server.properties" > .cache/kafka/server.properties
    echo "auto.create.topics.enable=false" >> .cache/kafka/server.properties
    "$HOME_DIR/bin/kafka-storage.sh" format --standalone -t "$("$HOME_DIR/bin/kafka-storage.sh" random-uuid)" \
      -c .cache/kafka/server.properties >/dev/null
    nohup "$HOME_DIR/bin/kafka-server-start.sh" .cache/kafka/server.properties > .cache/kafka/server.log 2>&1 &
    echo $! > .cache/kafka/pid
    for _ in $(seq 1 60); do ready && { echo "Kafka is running on localhost:9092"; exit 0; }; sleep 0.5; done
    tail -20 .cache/kafka/server.log; exit 1 ;;
  stop)
    if [ -f .cache/kafka/pid ]; then kill "$(cat .cache/kafka/pid)" 2>/dev/null || true; rm -f .cache/kafka/pid
    elif use_docker; then docker compose down -v; fi ;;
  *) echo "usage: scripts/kafka.sh start|stop"; exit 2 ;;
esac
