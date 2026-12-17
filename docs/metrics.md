# Exported Metrics

This document lists all exported metrics in an exemplary way.

## Exporter Metrics

```
# HELP kminion_exporter_up Build info about this Prometheus Exporter. Gauge value is 0 if one or more scrapes have failed.
# TYPE kminion_exporter_up gauge
kminion_exporter_up{version="sha-0ab0dcdf862f7a34b06998cd2d980148e048151a"} 1

# HELP kminion_exporter_offset_consumer_records_consumed_total The number of offset records that have been consumed by the internal offset consumer
# TYPE kminion_exporter_offset_consumer_records_consumed_total counter
kminion_exporter_offset_consumer_records_consumed_total 5.058244883e+09
```

## Kafka Metrics

### General / Cluster Metrics

```
# HELP kminion_kafka_broker_info Kafka broker information
# TYPE kminion_kafka_broker_info gauge
kminion_kafka_broker_info{address="broker-9.analytics-prod.kafka.example.com",broker_id="9",is_controller="false",port="9092",rack_id="europe-west1-b"} 1

# HELP kminion_kafka_cluster_info Kafka cluster information
# TYPE kminion_kafka_cluster_info gauge
kminion_kafka_cluster_info{broker_count="12",cluster_id="UYZJg8bhT_6SxhsdaQZEQ",cluster_version="v2.6",controller_id="6"} 1
```

For a Redpanda cluster, `cluster_version` is `redpanda`. Redpanda does not expose its version via the Kafka API.

### Log Dir Metrics

```
# HELP kminion_kafka_broker_log_dir_size_total_bytes The summed size in bytes of all log dirs for a given broker
# TYPE kminion_kafka_broker_log_dir_size_total_bytes gauge
kminion_kafka_broker_log_dir_size_total_bytes{address="broker-9.analytics-prod.kafka.example.com",broker_id="9",port="9092",rack_id="europe-west1-b"} 8.32654935115e+11

# HELP kminion_kafka_topic_log_dir_size_total_bytes The summed size in bytes of partitions for a given topic. This includes the used space for replica partitions.
# TYPE kminion_kafka_topic_log_dir_size_total_bytes gauge
kminion_kafka_topic_log_dir_size_total_bytes{topic_name="__consumer_offsets"} 9.026554258e+09
```

### Connection Health Check Metrics

```
# HELP kminion_kafka_connection_probe_attempts_total Number of times kminion tried to open a fresh connection to a broker to verify it still accepts new Kafka connections
# TYPE kminion_kafka_connection_probe_attempts_total counter
kminion_kafka_connection_probe_attempts_total{broker_id="9"} 42

# HELP kminion_kafka_connection_probe_failures_total Number of times kminion failed to open a fresh connection to a broker
# TYPE kminion_kafka_connection_probe_failures_total counter
kminion_kafka_connection_probe_failures_total{broker_id="9"} 0

# HELP kminion_kafka_connection_probe_last_success_timestamp_seconds Unix timestamp of the last time kminion successfully opened a fresh connection to a broker
# TYPE kminion_kafka_connection_probe_last_success_timestamp_seconds gauge
kminion_kafka_connection_probe_last_success_timestamp_seconds{broker_id="9"} 1.694612345e+09

# HELP kminion_kafka_connection_probe_tick_failures_total Number of connection health check ticks that failed before any broker could be probed (e.g. failed to create a client or list brokers)
# TYPE kminion_kafka_connection_probe_tick_failures_total counter
kminion_kafka_connection_probe_tick_failures_total 0
```

### Topic & Partition Metrics

```
# HELP kminion_kafka_topic_info Info labels for a given topic
# TYPE kminion_kafka_topic_info gauge
kminion_kafka_topic_info{cleanup_policy="compact",partition_count="1",replication_factor="1",topic_name="_confluent-ksql-default__command_topic"} 1

# HELP kminion_kafka_topic_partition_low_water_mark Partition Low Water Mark
# TYPE kminion_kafka_topic_partition_low_water_mark gauge
kminion_kafka_topic_partition_low_water_mark{partition_id="0",topic_name="__consumer_offsets"} 0

# HELP kminion_kafka_topic_low_water_mark_sum Sum of all the topic's partition low water marks
# TYPE kminion_kafka_topic_low_water_mark_sum gauge
kminion_kafka_topic_low_water_mark_sum{topic_name="__consumer_offsets"} 0

# HELP kminion_kafka_topic_partition_high_water_mark Partition High Water Mark
# TYPE kminion_kafka_topic_partition_high_water_mark gauge
kminion_kafka_topic_partition_high_water_mark{partition_id="0",topic_name="__consumer_offsets"} 2.04952001e+08

# HELP kminion_kafka_topic_high_water_mark_sum Sum of all the topic's partition high water marks
# TYPE kminion_kafka_topic_high_water_mark_sum gauge
kminion_kafka_topic_high_water_mark_sum{topic_name="__consumer_offsets"} 1.512023846873e+12
```

### Consumer Group Metrics

```
# HELP kminion_kafka_consumer_group_info Consumer Group info metrics. It will report 1 if the group is in the stable state, otherwise 0.
# TYPE kminion_kafka_consumer_group_info gauge
kminion_kafka_consumer_group_info{coordinator_id="0",group_id="bigquery-sink",protocol="range",protocol_type="consumer",state="Stable"} 1

# HELP kminion_kafka_consumer_group_members Consumer Group member count metrics. It will report the number of members in the consumer group
# TYPE kminion_kafka_consumer_group_members gauge
kminion_kafka_consumer_group_members{group_id="bigquery-sink"} 2

# HELP kminion_kafka_consumer_group_empty_members Consumer Group Empty Members. It will report the number of members in the consumer group with no partition assigned
# TYPE kminion_kafka_consumer_group_empty_members gauge
kminion_kafka_consumer_group_empty_members{group_id="bigquery-sink"} 1

# HELP kminion_kafka_consumer_group_topic_members Consumer Group topic member count metrics. It will report the number of members in the consumer group assigned on a given topic
# TYPE kminion_kafka_consumer_group_topic_members gauge
kminion_kafka_consumer_group_topic_members{group_id="bigquery-sink",topic_name="shop-activity"} 4

# HELP kminion_kafka_consumer_group_topic_assigned_partitions Consumer Group topic partitions count metrics. It will report the number of partitions assigned in the consumer group for a given topic
# TYPE kminion_kafka_consumer_group_topic_assigned_partitions gauge
kminion_kafka_consumer_group_topic_assigned_partitions{group_id="bigquery-sink",topic_name="shop-activity"} 32

# HELP kminion_kafka_consumer_group_topic_partition_assignment_info It will report 1 for each partition and the consumer group member that is assigned to it
# TYPE kminion_kafka_consumer_group_topic_partition_assignment_info gauge
kminion_kafka_consumer_group_topic_partition_assignment_info{client_host="/10.0.4.17",client_id="bigquery-sink-1",group_id="bigquery-sink",member_id="bigquery-sink-1-6f1c2a9e-3b7d-4c55-9a0e-2d8f1b6e4c13",partition_id="10",topic_name="shop-activity"} 1

# HELP kminion_kafka_consumer_group_topic_offset_sum The sum of all committed group offsets across all partitions in a topic
# TYPE kminion_kafka_consumer_group_topic_offset_sum gauge
kminion_kafka_consumer_group_topic_offset_sum{group_id="bigquery-sink",topic_name="shop-activity"} 4.259513e+06

# HELP kminion_kafka_consumer_group_topic_partition_offset The committed offset of a consumer group for a partition
# TYPE kminion_kafka_consumer_group_topic_partition_offset gauge
kminion_kafka_consumer_group_topic_partition_offset{group_id="bigquery-sink",partition_id="10",topic_name="shop-activity"} 132918

# HELP kminion_kafka_consumer_group_topic_partition_lag The number of messages a consumer group is lagging behind the latest offset of a partition
# TYPE kminion_kafka_consumer_group_topic_partition_lag gauge
kminion_kafka_consumer_group_topic_partition_lag{group_id="bigquery-sink",partition_id="10",topic_name="shop-activity"} 147481

# HELP kminion_kafka_consumer_group_topic_lag The number of messages a consumer group is lagging behind across all partitions in a topic
# TYPE kminion_kafka_consumer_group_topic_lag gauge
kminion_kafka_consumer_group_topic_lag{group_id="bigquery-sink",topic_name="shop-activity"} 147481

# HELP kminion_kafka_consumer_group_offset_commits_total The number of offsets committed by a group
# TYPE kminion_kafka_consumer_group_offset_commits_total counter
kminion_kafka_consumer_group_offset_commits_total{group_id="bigquery-sink"} 1098
```

`kminion_kafka_consumer_group_topic_partition_assignment_info` is exported only if you set
`minion.consumerGroups.exportPartitionAssignments` to `true`. Member IDs change on each rebalance, so this metric can
create many short-lived series. Only partitions that exist in the cluster are exported. The metric shows the host
address of each consumer, so restrict access to the `/metrics` endpoint. To show the member of each partition next to
its lag, use:

```promql
kminion_kafka_consumer_group_topic_partition_lag
  * ignoring (member_id, client_id, client_host) group_left (member_id, client_id, client_host)
kminion_kafka_consumer_group_topic_partition_assignment_info
```

`kminion_kafka_consumer_group_topic_partition_offset` is exported only if you set
`minion.consumerGroups.exportPartitionOffsets` to `true`. It requires the consumer group granularity `partition`.

### End-to-End Metrics

```
# HELP kminion_end_to_end_messages_produced_total Number of messages that kminion's end-to-end test has tried to send to kafka
# TYPE kminion_end_to_end_messages_produced_total counter
kminion_end_to_end_messages_produced_total 384

# HELP kminion_end_to_end_offset_commits_total Counts how many times kminions end-to-end test has committed messages
# TYPE kminion_end_to_end_offset_commits_total counter
kminion_end_to_end_offset_commits_total 18

# HELP kminion_end_to_end_messages_received_total Number of *matching* messages kminion received. Every roundtrip message has a minionID (randomly generated on startup) and a timestamp. Kminion only considers a message a match if it it arrives within the configured roundtrip SLA (and it matches the minionID)
# TYPE kminion_end_to_end_messages_received_total counter
kminion_end_to_end_messages_received_total 383

# HELP kminion_end_to_end_produce_latency_seconds Time until we received an ack for a produced message
# TYPE kminion_end_to_end_produce_latency_seconds histogram
kminion_end_to_end_produce_latency_seconds_bucket{partitionId="0",le="0.005"} 0

# HELP kminion_end_to_end_offset_commit_latency_seconds Time kafka took to respond to kminion's offset commit
# TYPE kminion_end_to_end_offset_commit_latency_seconds histogram
kminion_end_to_end_offset_commit_latency_seconds_bucket{groupCoordinatorBrokerId="0",le="0.005"} 0

# HELP kminion_end_to_end_roundtrip_latency_seconds Time it took between sending (producing) and receiving (consuming) a message
# TYPE kminion_end_to_end_roundtrip_latency_seconds histogram
kminion_end_to_end_roundtrip_latency_seconds_bucket{partitionId="0",le="0.005"} 0

# HELP kminion_end_to_end_messages_lost_total Number of messages that have been produced successfully but not received within the configured SLA duration
# TYPE kminion_end_to_end_messages_lost_total counter
kminion_end_to_end_messages_lost_total{partition_id="0"} 0

# HELP kminion_end_to_end_messages_produced_failed_total Number of messages failed to produce to Kafka because of a timeout or failure
# TYPE kminion_end_to_end_messages_produced_failed_total counter
kminion_end_to_end_messages_produced_failed_total{partition_id="0"} 0

# HELP kminion_end_to_end_messages_produced_in_flight Number of messages that kminion's end-to-end test produced but has not received an answer for yet
# TYPE kminion_end_to_end_messages_produced_in_flight gauge
kminion_end_to_end_messages_produced_in_flight{partition_id="0"} 0
```
