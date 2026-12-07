# Bridge design: MQTT → Kafka

The bridge (`bridge/`) subscribes to HSL's HFP MQTT feed and forwards every
message to Kafka. It is the only entry point of live data into the pipeline.

**Principle: the bridge moves bytes, it does not interpret them.** It does not
parse the JSON payload, deduplicate, or fix anything. Cleaning happens in Spark
(Phase 4–5), where a bad decision can be corrected by replaying from Kafka or
the bronze lake. A bug in the bridge would destroy the original data with no way
back.

## Input

- Broker `mqtt.hsl.fi:8883` (TLS), QoS 0: messages lost while disconnected are
  never redelivered.
- Topics `/hfp/v2/journey/ongoing/{vp,arr,dep}/tram/#`.
- Volume (see [data_profile.md](data_profile.md)): ~470 msg/s on a weekday
  afternoon (~117 trams × 1 VP/s × 4 copies + ARR/DEP).

## Message contract: `hfp.raw`

| Part | Content | Example |
|---|---|---|
| key | `"{oper}/{veh}"` from the MQTT topic, leading zeros stripped | `"40/620"` |
| value | JSON envelope, UTF-8 (below) | |
| timestamp | Kafka producer default (send time) | |

Value:

```json
{
  "topic": "/hfp/v2/journey/ongoing/vp/tram/0040/00620/2015/2/Itäkeskus (M)/17:01/2118404/4/60;24/28/11/86",
  "payload": "{\"VP\":{\"desi\":\"15\",\"dir\":\"2\",\"oper\":40,\"veh\":620,\"tst\":\"2026-11-25T15:18:28.250Z\", ...}}",
  "received_at": "2026-11-25T15:18:33.747+00:00"
}
```

- `topic`: the MQTT topic, unchanged.
- `payload`: the MQTT payload, unchanged, as a string.
- `received_at`: bridge wall clock (UTC, ISO 8601, ms) taken first thing in
  `on_message`.

### Why this key

- Kafka keeps order only within a partition. Keying by vehicle puts every
  message of one tram in one partition, in arrival order, so per-vehicle logic
  in Spark sees a consistent sequence.
- `oper`/`veh` are read from the topic (split on `/`, fields 7 and 8), so the
  bridge never parses JSON on the hot path.
- Leading zeros are stripped (`0040/00620` → `40/620`) to match the integer
  `oper`/`veh` columns in `silver`.
- ~120 vehicles hash evenly enough over 3 partitions. Keying by `route` would
  put busy routes on one partition.

### Why a JSON envelope (not raw payload + headers)

- It is exactly the JSONL format of the Phase 1 captures, so
  `scripts/profile_hfp.py`, the fixtures in `tests/fixtures/` and the Spark
  schema work on Kafka data unchanged.
- It is readable in Kafka UI.
- Cost: the payload is escaped once more (~530 B per message instead of ~300 B).
  Batch compression removes most of it.

## Dead-letter queue: `hfp.dlq`

The bridge only checks the envelope, never the content.

| Problem | Destination |
|---|---|
| Topic does not match the expected pattern (cannot build the key) | `hfp.dlq`, `error: "bad_topic"` |
| Payload is not valid UTF-8 | `hfp.dlq`, `error: "bad_encoding"`, payload base64-encoded |
| Payload is broken JSON, missing `tst`, null coordinates, ... | **`hfp.raw`**: Spark detects and routes it |

DLQ value = the `hfp.raw` envelope plus an `error` field. DLQ messages have no
key (1 partition, 7-day retention).

## Delivery guarantees

- Source side: at-most-once (MQTT QoS 0). Gaps during disconnects are expected
  and must be logged, not hidden.
- Kafka side: at-least-once. Producer with `acks=all` and
  `enable.idempotence=true`, so retries do not create extra copies in Kafka.
- Duplicates are normal: every VP arrives 4 times from the source. Dedup on
  `(event, oper, veh, tst)` with a 2-minute watermark is done in Spark.

## Volume estimate

| | Size |
|---|---|
| Uncompressed | 470 msg/s × 530 B ≈ 250 KB/s ≈ 21 GB/day |
| Compressed (lz4/zstd, batched) | ~5–10× smaller (zlib on 5,000 sample rows: 20×, helped by the 4 copies) |
| `hfp.raw` at 48 h retention | ~4–8 GB on disk |

Deduplicating in the bridge would cut this by ~75%, but it would make the bridge
stateful and lossy on bugs. Rejected: disk is cheaper than lost data.

## Non-goals

- No JSON parsing, validation or type conversion.
- No deduplication.
- No enrichment (GTFS joins happen in dbt).
- No buffering to local disk during Kafka outages (Kafka runs on the same host;
  if it is down, the bridge logs and drops).

## Open: depends on the client-lag experiment

`scripts/lag_probe.py` will show whether the capture client's lag in Phase 1
came from the network or from processing in `on_message`.

- **Processing:** `on_message` only builds the record and pushes it onto an
  in-memory queue. A separate thread calls the Kafka producer.
- **Network:** calling `producer.produce()` directly in `on_message` is enough
  (it is non-blocking and batches internally). Focus on detecting and logging
  disconnects and gaps.