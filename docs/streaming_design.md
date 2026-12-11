# Streaming design: Kafka `hfp.raw` → bronze, silver, DLQ (Phase 4)

One Spark Structured Streaming application reads `hfp.raw` and writes four sinks.
Every number referenced here comes from `docs/data_profile.md`.

```
                          ┌─► bronze      Parquet, lake/bronze/hfp/
Kafka hfp.raw ─► Spark ───┼─► silver.vehicle_position   (VP, deduplicated)
                          ├─► silver.stop_event         (ARR / DEP)
                          └─► Kafka hfp.dlq             (records that cannot be parsed)
```

## Input

| Part | Content |
|---|---|
| Key | `"<oper>/<veh>"`, no leading zeros (bridge, see `docs/bridge_design.md`) |
| Value | JSON envelope `{"topic", "payload" (raw text), "received_at" (UTC, ms)}` |
| Volume | ~470 msg/s at peak, VP 4 copies each, ARR/DEP 1 copy |

## Queries

Four independent queries, each with its own checkpoint. A failing sink does not stop the others;
the price is reading Kafka four times (cheap on one local broker).

| Query | Checkpoint | Trigger | Sink |
|---|---|---|---|
| `bronze` | `checkpoints/bronze` | 5 min | Parquet, append |
| `vehicle_position` | `checkpoints/vehicle_position` | 10 s | Postgres via `foreachBatch` |
| `stop_event` | `checkpoints/stop_event` | 30 s | Postgres via `foreachBatch` |
| `dlq` | `checkpoints/dlq` | 1 min | Kafka `hfp.dlq` |

First run starts at `earliest`; after that the checkpoint decides. `maxOffsetsPerTrigger` caps the
first batch so a backlog of 48 h does not arrive as one huge batch.

## Bronze

- Immutable, append only: the Kafka value as text, plus `kafka_partition`, `kafka_offset`,
  `kafka_timestamp`. Nothing is parsed beyond what the folder layout needs.
- Layout: `lake/bronze/hfp/ingest_date=YYYY-MM-DD/event_type=VP|ARR|DEP|unknown/`.
  `ingest_date` comes from the Kafka timestamp (always present, UTC); `event_type` from the topic in
  the envelope, `unknown` if the envelope cannot be read. So every record reaches bronze, even broken ones.
- Sparse trigger (5 min) to limit small files.
- Bronze is the full history: silver keeps VP for 3 days only.

## Parsing (shared by silver and DLQ)

1. Envelope: `from_json` → `topic`, `payload`, `received_at`.
2. Payload: `from_json` with a map schema, `map<string, struct<...>>`. The single map key is the
   event type (`VP`, `ARR`, `DEP`).
3. Lenient types: numbers as double, codes as text, so one odd value does not break a whole record.
4. `stop` and `route` are text (`route` contains letters; GTFS `stop_id` is text). `stop` is read
   from the payload, never from the topic (issue 9).

A record goes to the DLQ when: the envelope is not JSON, the payload is not JSON or not of the form
`{"<EVENT>": {...}}`, or `tst`, `oper` or `veh` is missing.

## Silver: vehicle positions

- `dropDuplicatesWithinWatermark(["oper", "veh", "tst"])` with `withWatermark("tst", "2 minutes")`.
  Largest observed lateness of ordinary VP: 28.1 s; copies of one VP up to 28.6 s apart (issues 21, 22).
- VP that are later than the watermark are dropped: a position 78 minutes old is useless for the live
  map, and bronze still has it. The count is logged (`numRowsDroppedByWatermark`).
- Postgres primary key `(oper, veh, tst)` + `ON CONFLICT DO NOTHING` catches anything left, including
  replays after a restart.

## Silver: stop events (ARR, DEP)

- **No watermark, no dedup in Spark** (issue 23). The source sends ARR/DEP once (1,329 of 1,329 in the
  profile), and the primary key `(event_type, oper, veh, tst)` + `ON CONFLICT DO NOTHING` makes the
  write idempotent. This keeps late flushes (up to 78 min, 78 ARR/DEP on 2026-12-07) that a 2-minute
  watermark would drop.
- Without a stateful operator the query keeps no state, so it never grows.

## DLQ

- Same Kafka key as the input record.
- Value: JSON `{"error": "<reason>", "source": {"partition", "offset"}, "value": "<original value>"}`.
  Reasons: `bad_envelope`, `bad_payload`, `missing_fields`.

## Postgres sink

- `foreachBatch` + `psycopg2`, one connection per Spark partition, `execute_values` in pages,
  `INSERT ... ON CONFLICT DO NOTHING`. The JDBC sink cannot do `ON CONFLICT`.
- Login role `pipeline`; each session runs `SET TIME ZONE 'UTC'`.

## Time zones

- Every timestamp is UTC: Spark session time zone, JVM `user.timezone`, Python `TZ`, Postgres session.
- `oday` and `start` stay as Helsinki-local text, to match the GTFS schedule later.

## Settings that are fixed at the first run

Changing these after a checkpoint exists means deleting the checkpoint.

| Setting | Value |
|---|---|
| `spark.sql.shuffle.partitions` | 3 (= Kafka partitions) |
| State store | RocksDB |
| Dedup key and watermark column | `(oper, veh, tst)`, `tst` |

## Metrics (logged every 30 s)

Rows in and out per batch, input rate, rows in state, rows dropped by the watermark, DLQ count.

## Non-goals

- No joins with GTFS (Phase 7, dbt).
- No aggregation or KPIs (gold, Phase 8).
