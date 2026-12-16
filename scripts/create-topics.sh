#!/bin/sh
# Creates the six topics from the design. Run by the kafka-init container.
# Partitions cap parallelism: one consumer in a group reads one partition at a time.
# Counts follow the design for a laptop: normal starts at 12, high is smaller
# because that mail is rarer, and the retry and dead-letter topics stay small.
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:19092}"
TOPICS=/opt/kafka/bin/kafka-topics.sh

create() {
  topic="$1"
  partitions="$2"
  "$TOPICS" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1
}

create email.events.normal 12
create email.events.high 3
create email.retry.30s 3
create email.retry.5m 3
create email.retry.1h 3
create email.dlt 3

touch /tmp/topics-ready
echo "topics ready"
# Stay up so `docker compose ps` can show this step healthy instead of exited.
tail -f /dev/null
