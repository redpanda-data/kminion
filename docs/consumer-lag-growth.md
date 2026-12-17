# Consumer Lag Growth

The total lag of a consumer group can hide one partition that falls behind. The total lag can go down while
the lag of one partition goes up. This document shows PromQL queries that find that partition.

KMinion exports the raw values. Prometheus calculates the rates.

## Requirements

- Set `minion.consumerGroups.granularity` to `partition` (default).
- Set `minion.topics.granularity` to `partition` (default). Only the "End/s" query needs it.
- Set `minion.consumerGroups.exportPartitionOffsets` to `true`. Only the "Commit/s" query needs it. The
  option is off by default, because it adds one metric series for each partition lag series.
- Use a range window that holds 4 or more scrapes. The examples use `[5m]`, which works for a scrape
  interval of up to 75 seconds.

## Queries

| Value | Unit | PromQL |
|-------|------|--------|
| Lag | offsets | `kminion_kafka_consumer_group_topic_partition_lag` |
| Lag growth (Δlag/s) | offsets/s | `deriv(kminion_kafka_consumer_group_topic_partition_lag[5m])` |
| End/s | offsets/s | `deriv(kminion_kafka_topic_partition_high_water_mark[5m])` |
| Commit/s | offsets/s | `deriv(kminion_kafka_consumer_group_topic_partition_offset[5m])` |

If `exportPartitionOffsets` is off, calculate Commit/s from the high water mark and the lag. This query
needs `minion.topics.granularity` set to `partition`:

```promql
deriv(kminion_kafka_topic_partition_high_water_mark[5m])
  - ignoring(group_id) group_right()
deriv(kminion_kafka_consumer_group_topic_partition_lag[5m])
```

The share is the part of the group's lag growth that comes from one partition. Partitions with a lag that
goes down count as 0. If no partition of the group has a lag that goes up, the query returns no value for
the group.

```promql
clamp_min(deriv(kminion_kafka_consumer_group_topic_partition_lag[5m]), 0)
  / ignoring(topic_name, partition_id) group_left()
(
  sum without (topic_name, partition_id) (
    clamp_min(deriv(kminion_kafka_consumer_group_topic_partition_lag[5m]), 0)
  ) > 0
)
```

The 10 partitions with the fastest lag growth in each group. `without` keeps the labels of the scrape target, so that
the query does not mix the results of two KMinion instances or two clusters:

```promql
topk without (topic_name, partition_id) (10, deriv(kminion_kafka_consumer_group_topic_partition_lag[5m]))
```

## Recording rules and alert

The alert fires when one partition has 75% or more of the group's lag growth, and its lag grows by 10 or
more offsets per second. Change the values for your workload.

```yaml
groups:
  - name: kminion-consumer-lag-growth
    rules:
      - record: kminion:consumer_group_topic_partition_lag:deriv5m
        expr: deriv(kminion_kafka_consumer_group_topic_partition_lag[5m])

      - record: kminion:consumer_group_topic_partition_lag_growth:share5m
        expr: |
          clamp_min(kminion:consumer_group_topic_partition_lag:deriv5m, 0)
            / ignoring(topic_name, partition_id) group_left()
          (
            sum without (topic_name, partition_id) (
              clamp_min(kminion:consumer_group_topic_partition_lag:deriv5m, 0)
            ) > 0
          )

      - alert: KafkaConsumerLagGrowthConcentrated
        expr: |
          kminion:consumer_group_topic_partition_lag_growth:share5m >= 0.75
          and kminion:consumer_group_topic_partition_lag:deriv5m >= 10
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Lag of {{ $labels.group_id }} grows on one partition"
          description: >-
            Partition {{ $labels.partition_id }} of topic {{ $labels.topic_name }} has
            {{ $value | humanizePercentage }} of the lag growth of group {{ $labels.group_id }}.
```

## Limits

- An offset reset changes the lag in one step. The lag growth then shows a spike for the duration of the
  range window.
- KMinion exports lag only for partitions where the group has a committed offset. Partitions with no
  committed offset are not in the results.
- Offsets are not message counts. Compaction and transaction markers make gaps in the offsets.
- Lag growth uses the committed offset. A consumer that commits rarely shows a lag that goes up and then
  goes down in steps.
