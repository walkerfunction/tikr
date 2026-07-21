# Sample example — a 3-second rollup

A worked example of how tikr turns raw sub-second ticks into rolled-up bars.
It uses the shipped `asic_metrics` series (`config/specs/asic_metrics.yaml`):

- **Series:** `asic_metrics`
- **Rollup granularity:** `1s`
- **Dimensions:** `device_id`, `asic_id`, `port_id`
- **Measures:** 9 (multiple aggregations, including three views of `temperature`)
- **Output:** one OTLP metric per measure → Kafka topic `tikr-bars-asic-1s`

The example follows a single dimension tuple
`(device_id=sw1, asic_id=asic0, port_id=swp1)` across 3 seconds.

## How the spec is written

Everything below is **pure config** — this YAML defines the series, the group-by
keys, the measures, the rollup window, and the output. No code changes:

```yaml
series: asic_metrics             # series name → drives the rollup engine + topic

timestamp:
  field: timestamp_ns            # tick field used for event-time bucketing
  precision: nanosecond

dimensions:                      # the group-by keys (the tuple)
  - { name: device_id, type: string }
  - { name: asic_id,   type: string }
  - { name: port_id,   type: string }

metrics:                         # the measures — each = name + source field + aggregation
  - { name: temp_max,           field: temperature,      type: int64,  aggregation: max }
  - { name: temp_min,           field: temperature,      type: int64,  aggregation: min }
  - { name: temp_avg_numerator, field: temperature,      type: int64,  aggregation: sum }
  - { name: crc_errors_total,   field: crc_errors_delta, type: uint64, aggregation: sum }
  - { name: packet_drops_total, field: packet_drops,     type: uint64, aggregation: sum }
  - { name: memory_util_max,    field: memory_util_bps,  type: int64,  aggregation: max }
  - { name: sample_count,                                type: uint64, aggregation: count }  # no field
  # … voltage_min / voltage_max …

granularity:
  rollup: 1s                     # bucket width (1s, 5s, 1m, …)

output:
  kafka:
    topic: tikr-bars-asic-1s     # OTLP bars land here
    encoding: otlp
    on_failure: drop
```

Field by field:

| YAML | meaning |
|---|---|
| `series` | series name; also the rollup-engine identity and topic base |
| `timestamp.field` | which tick field carries event-time (bucketed at `precision`) |
| `dimensions[]` | group-by keys; the rollup buckets by the **full tuple**, and each becomes an OTLP attribute on the bar |
| `metrics[]` | the measures. Each = `name` (output metric) + `field` (source field in the tick; **omit for `count`**) + `type` + `aggregation` |
| `aggregation` | one of `first / last / min / max / sum / count` (no native `avg`) |
| `granularity.rollup` | bucket width |
| `output.kafka` | destination topic, `encoding: otlp`, and `on_failure` policy |

Two idioms to note:
- **Same field, many aggregations** — `temperature` appears three times (`max`,
  `min`, `sum`) to get all three views in one pass.
- **Average = numerator + count** — since there's no `avg`, pair a `sum`
  (`temp_avg_numerator`) with a `count` (`sample_count`) and divide downstream.

To add a measure, add a line under `metrics`. To roll up at a coarser dimension,
define a **second series** with fewer `dimensions`. Either way — config only.

## Input — raw ticks (sub-second)

| t (s) | temperature | voltage_mv | crc_errors_delta | packet_drops | memory_util_bps |
|------:|------------:|-----------:|-----------------:|-------------:|----------------:|
| 0.1 | 70 | 1200 | 2 | 0 | 50 |
| 0.4 | 72 | 1195 | 1 | 3 | 55 |
| 0.8 | 71 | 1205 | 0 | 1 | 52 |
| 1.2 | 74 | 1190 | 4 | 2 | 60 |
| 1.7 | 76 | 1188 | 1 | 0 | 58 |
| 2.3 | 73 | 1201 | 0 | 5 | 57 |
| 2.9 | 75 | 1198 | 3 | 1 | 62 |

## Output — 3 rolled-up bars (one per 1s bucket)

| measure | aggregation | **[0,1)** · 3 ticks | **[1,2)** · 2 ticks | **[2,3)** · 2 ticks |
|---|---|---:|---:|---:|
| `temp_max` | max | 72 | 76 | 75 |
| `temp_min` | min | 70 | 74 | 73 |
| `temp_avg_numerator` | sum | 213 | 150 | 148 |
| `voltage_min` | min | 1195 | 1188 | 1198 |
| `voltage_max` | max | 1205 | 1190 | 1201 |
| `crc_errors_total` | sum | 3 | 5 | 3 |
| `packet_drops_total` | sum | 4 | 2 | 6 |
| `memory_util_max` | max | 55 | 60 | 62 |
| `sample_count` | count | 3 | 2 | 2 |
| _derived_ `temp_avg` = num / count | — | 213/3 = **71** | 150/2 = **75** | 148/2 = **74** |

Each bar carries the dimension attributes `device_id=sw1, asic_id=asic0,
port_id=swp1` and is published as OTLP to `tikr-bars-asic-1s`. So 7 raw ticks
across 3 seconds collapse into **3 bars**, each holding all 9 measures.

## From spec to the OTLP message

`BarToOTLP` (`pkg/output/otlp.go`) turns each bar into an OTLP `ResourceMetrics`.
The spec drives every part of it:

| Spec field | OTLP field |
|---|---|
| `series` | metric-name prefix (`asic_metrics.…`), resource attr `tikr.series`, scope name |
| `metrics[].name` | metric-name suffix → `asic_metrics.temp_max`, etc. |
| `dimensions[]` | each becomes a data-point **attribute** (string KeyValue) |
| bucket end (`granularity.rollup`) | `TimeUnixNano` = bucket timestamp; `StartTimeUnixNano` = first tick in bucket |
| every measure value | a **Gauge** `NumberDataPoint`, `AsInt` (int64) |
| `output.kafka` | `encoding: otlp` selects this encoder; `topic` is the destination |

Each measure is emitted as its **own Gauge metric** (point-in-time aggregation for
the bucket, not a counter), a `tick_count` metric is auto-added, and metrics are
sorted by name for deterministic output.

Concretely, the **[0,1)** bar from the table above serializes to:

```jsonc
ResourceMetrics {
  resource.attributes: { service.name: "tikr", tikr.series: "asic_metrics" }
  scope: { name: "tikr", version: "<build>" }
  metrics: [                                  // one Gauge per measure, sorted by name
    { name: "asic_metrics.crc_errors_total",   gauge: 3,    time: <t=1s>,  attrs{device_id:sw1, asic_id:asic0, port_id:swp1} },
    { name: "asic_metrics.memory_util_max",    gauge: 55,   time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.packet_drops_total", gauge: 4,    time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.sample_count",       gauge: 3,    time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.temp_avg_numerator", gauge: 213,  time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.temp_max",           gauge: 72,   time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.temp_min",           gauge: 70,   time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.tick_count",         gauge: 3,    time: <t=1s>,  attrs{…} },   // auto-added
    { name: "asic_metrics.voltage_max",        gauge: 1205, time: <t=1s>,  attrs{…} },
    { name: "asic_metrics.voltage_min",        gauge: 1195, time: <t=1s>,  attrs{…} }
  ]
}
```

The dimensions become **attributes** (so a backend groups/filters by
`device_id`/`asic_id`/`port_id`), and `StartTimeUnixNano`→`TimeUnixNano` marks the
bucket span. Marshaled to protobuf, this is published to `tikr-bars-asic-1s` and is
readable by any OTel-compatible backend (Grafana, Datadog, ClickHouse, …).

```mermaid
flowchart LR
    BAR["bar [0,1)<br/>dims + 9 measures"] --> ENC["BarToOTLP"]
    ENC --> RM["ResourceMetrics<br/>resource service.name, tikr.series"]
    RM --> M1["Gauge asic_metrics.temp_max = 72"]
    RM --> M2["Gauge asic_metrics.crc_errors_total = 3"]
    RM --> M3["… one Gauge per measure + tick_count"]
    M1 --> KO["OTLP protobuf → tikr-bars-asic-1s"]
    M2 --> KO
    M3 --> KO
```

## Multiple dimensions run independently

The rollup groups by the **full dimension tuple**, so each distinct
`(device_id, asic_id, port_id)` gets its own buckets and its own bars over the
same window — all to the same topic, told apart by the dimension attributes:

```mermaid
flowchart LR
    T["raw ticks<br/>asic_metrics"] --> R["RollupEngine<br/>group by device_id, asic_id, port_id<br/>1s buckets"]
    R --> B1["sw1 · asic0 · swp1<br/>3 bars"]
    R --> B2["sw1 · asic0 · swp2<br/>3 bars"]
    R --> B3["sw1 · asic1 · swp1<br/>3 bars"]
    B1 --> K["OTLP to tikr-bars-asic-1s"]
    B2 --> K
    B3 --> K
```

Over 3 seconds you get `3 × (number of active tuples)` bars.

## Notes

- **Multiple measures, one pass.** Every tick updates all 9 aggregators in the
  bucket at once; adding a measure is cheap (one more aggregator per bucket).
- **Same field, multiple aggregations.** `temperature` is rolled up three ways
  (`max`, `min`, `sum`). `network_flows` does the same for `latency_us`.
- **No native average.** Aggregations are `first / last / min / max / sum /
  count`. Averages are stored as a `*_numerator` (sum) plus a `count`, and the
  consumer divides — e.g. `temp_avg = temp_avg_numerator / sample_count`.
- **Cost model.** Dimensions multiply bucket count (cardinality budget);
  measures add a fixed number of aggregators per bucket (cheap).
