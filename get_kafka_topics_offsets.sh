#!/bin/bash

# CONFIGURATION
KAFKA_REST="http://localhost:8090"  # Replace with your Kafka REST endpoint
CLUSTER_ID=$(curl -s "$KAFKA_REST/v3/clusters" | jq -r '.data[0].cluster_id')

if [[ -z "$CLUSTER_ID" ]]; then
  echo "Failed to get Kafka cluster ID"
  exit 1
fi

# Get all topic names
TOPICS=$(curl -s "$KAFKA_REST/v3/clusters/$CLUSTER_ID/topics" | jq -r '.data[].topic_name')

echo "Kafka Topic Lag Summary:"
echo "========================"

for topic in $TOPICS; do
  # Get partition offsets for topic
  partitions=$(curl -s "$KAFKA_REST/v3/clusters/$CLUSTER_ID/topics/$topic/partitions" | jq -c '.data[]')

  total_lag=0

  while IFS= read -r partition; do
    partition_id=$(echo "$partition" | jq -r '.partition_id')

    # Get latest offset (log_end_offset)
    log_end_offset=$(curl -s "$KAFKA_REST/v3/clusters/$CLUSTER_ID/topics/$topic/partitions/$partition_id/replica-statuses" \
      | jq -r '.data[] | select(.broker_role == "leader") | .log_end_offset')

    # Get earliest offset
    earliest_offset=$(curl -s "$KAFKA_REST/v3/clusters/$CLUSTER_ID/topics/$topic/partitions/$partition_id" \
      | jq -r '.partition | .earliest_offset')

    lag=$((log_end_offset - earliest_offset))
    total_lag=$((total_lag + lag))
  done <<< "$partitions"

  echo "Topic: $topic | Lag: $total_lag"
done
