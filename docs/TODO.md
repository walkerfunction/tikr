# TODO

## OTLP ingest — latch incoming OTLP onto a spec by resource

**Status:** idea / not started.

Today ingest is tikr's own gRPC `IngestTicks` stream where the producer sets
`req.Series` explicitly. OTLP is output-only (`BarToOTLP`). Goal: also accept
**incoming OTLP** and route each `ResourceMetrics` to the right spec by matching
its **resource attributes** — the natural inverse of `BarToOTLP` (which already
stamps `resource.tikr.series` + `service.name`).

### Sketch

Add an `ingest.otlp` block to each series spec:

```yaml
ingest:
  otlp:
    match:                       # resource attrs that identify this series (AND)
      resource:
        - { key: service.name, equals: switch-agent }
        - { key: hw.type,      equals: asic }
      metric: { prefix: "asic." }        # optional extra gate
    map:                         # OTLP → tick
      dimensions: { device_id: resource[host.name], asic_id: point[asic.id], port_id: point[port.id] }
      fields:     { temperature: asic.temperature, voltage_mv: asic.voltage_mv, crc_errors_delta: asic.crc_errors }
```

- **Startup:** build a resource→spec index from all `ingest.otlp.match` rules
  (`otlp resource → series`), so ingest knows the mapping before any data.
- **Ingest:** an OTLP receiver evaluates each `ResourceMetrics` against the index
  → picks the series → decodes points into `core.Tick` (attrs→dims, metric→field)
  → hands to the existing `pipeline.Ingest`. Everything downstream (batcher,
  rollup, OTLP-out) is unchanged.

### Decisions to pin later

- **Match key:** resource attribute (index on one key like `tikr.series`, or an
  AND predicate list). Route per-resource, not per-data-point.
- **Precedence/ambiguity:** define order (first-match / most-specific / explicit
  priority); reject overlapping matchers at startup or resolve deterministically.
- **No-match:** send to an `ignored` sink + log — never silently drop (mirror the
  existing `unknown series` behavior).
- **Field/dim mapping** is required for foreign OTLP (source metric names ≠ tick
  field names). Re-ingesting tikr's own OTLP could match on `resource.tikr.series`
  alone (metric name is already `series.measure`).
- **Cardinality:** routing is cheap; downstream bucket cost is unchanged (dims).
