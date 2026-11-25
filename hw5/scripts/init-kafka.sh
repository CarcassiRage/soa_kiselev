#!/usr/bin/env bash
set -euo pipefail

brokers=kafka:29092,kafka-2:29092,kafka-3:29092

kafka-topics --bootstrap-server "$brokers" --create --if-not-exists \
  --topic movie-events --partitions 3 --replication-factor 2 \
  --config min.insync.replicas=1 --config cleanup.policy=delete

description=$(kafka-topics --bootstrap-server "$brokers" --describe --topic movie-events)
if [[ ! "$description" =~ PartitionCount:[[:space:]]+3([[:space:]]|$) ]]; then
  echo 'movie-events must have exactly 3 partitions' >&2
  exit 1
fi

for topic in movie-events _schemas __consumer_offsets __transaction_state; do
  if ! description=$(kafka-topics --bootstrap-server "$brokers" --describe --topic "$topic" 2>/dev/null); then
    continue
  fi
  factor=3
  if [[ "$topic" == movie-events ]]; then factor=2; fi
  if [[ "$description" =~ ReplicationFactor:[[:space:]]+$factor([[:space:]]|$) ]]; then
    continue
  fi
  if [[ ! "$description" =~ PartitionCount:[[:space:]]+([0-9]+) ]]; then
    echo "Cannot read partition count for $topic" >&2
    exit 1
  fi
  partitions=${BASH_REMATCH[1]}
  assignment=/tmp/reassign.json
  printf '{"version":1,"partitions":[' > "$assignment"
  for ((partition=0; partition<partitions; partition++)); do
    if ((partition > 0)); then printf ',' >> "$assignment"; fi
    printf '{"topic":"%s","partition":%d,"replicas":[' "$topic" "$partition" >> "$assignment"
    for ((replica=0; replica<factor; replica++)); do
      if ((replica > 0)); then printf ',' >> "$assignment"; fi
      printf '%d' "$(( (partition + replica) % 3 + 1 ))" >> "$assignment"
    done
    printf ']}' >> "$assignment"
  done
  printf ']}' >> "$assignment"
  kafka-reassign-partitions --bootstrap-server "$brokers" --reassignment-json-file "$assignment" --execute
  completed=false
  for ((attempt=0; attempt<60; attempt++)); do
    verification=$(kafka-reassign-partitions --bootstrap-server "$brokers" --reassignment-json-file "$assignment" --verify)
    printf '%s\n' "$verification"
    if [[ "$verification" != *"still in progress"* ]]; then
      completed=true
      break
    fi
    sleep 2
  done
  if [[ "$completed" != true ]]; then exit 1; fi
done

kafka-configs --bootstrap-server "$brokers" --entity-type topics --entity-name movie-events \
  --alter --add-config min.insync.replicas=1
kafka-topics --bootstrap-server "$brokers" --describe --topic movie-events
