"""Client-lag probe: subscribe to tram HFP with an on_message that (almost) only counts.

Question from docs/data_profile.md (open questions): is the capture client's lag
caused by the network or by our own message processing?

- Lag still grows with a near-empty on_message  -> network / broker side.
- No lag here, but lag in capture_sample.py      -> our processing is too slow.

Only 1 in SAMPLE_EVERY messages is parsed (to read tst and measure lateness),
so per-message cost stays close to zero.

Usage: python scripts/lag_probe.py [duration_s=600] [sample_every=100]
"""

import json
import ssl
import statistics
import sys
import time
from datetime import datetime

import paho.mqtt.client as mqtt

HOST, PORT = "mqtt.hsl.fi", 8883
TOPICS = [
    (f"/hfp/v2/journey/ongoing/{event}/tram/#", 0) for event in ("vp", "arr", "dep")
]
REPORT_S = 30
EXCESS_WARN_S = 5.0  # lag above the run's baseline that counts as "falling behind"
MIN_RATE = 350  # below this msg/s the load is too low to conclude anything


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"[connect] failed: {reason_code}", flush=True)
        return
    userdata["connects"] += 1
    client.subscribe(TOPICS)
    print(f"[connect] #{userdata['connects']} subscribed", flush=True)


def on_disconnect(client, userdata, flags, reason_code, properties):
    if userdata["stopping"]:
        return
    userdata["disconnects"] += 1
    print(f"[disconnect] {reason_code}", flush=True)


def on_message(client, userdata, msg):
    userdata["count"] += 1
    if userdata["count"] % userdata["sample_every"]:
        return
    # Sampled message: measure lateness = local clock - event time
    try:
        body = json.loads(msg.payload)
        tst = next(iter(body.values()))[
            "tst"
        ]  # payload is {"VP": {...}} / {"ARR": {...}}
        userdata["lags"].append(time.time() - datetime.fromisoformat(tst).timestamp())
    except (ValueError, KeyError, TypeError, StopIteration):
        userdata["bad"] += 1


def main() -> None:
    duration = int(sys.argv[1]) if len(sys.argv) > 1 else 600
    sample_every = int(sys.argv[2]) if len(sys.argv) > 2 else 100

    state = {
        "count": 0,
        "lags": [],
        "bad": 0,
        "connects": 0,
        "disconnects": 0,
        "stopping": False,
        "sample_every": sample_every,
    }
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, userdata=state)
    client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.connect(HOST, PORT, keepalive=60)
    client.loop_start()  # network loop runs in its own thread

    start = last_t = time.monotonic()
    last_count, last_cpu = 0, time.process_time()
    baseline = None  # smallest lag seen = clock offset + network floor
    rows = []

    print(f"probe: {duration}s, parse 1/{sample_every} messages", flush=True)
    try:
        while time.monotonic() - start < duration:
            time.sleep(REPORT_S)
            now, cpu, count = time.monotonic(), time.process_time(), state["count"]
            lags, state["lags"] = (
                state["lags"],
                [],
            )  # swap, not clear: thread-safe enough
            dt = now - last_t

            rate = (count - last_count) / dt
            cpu_pct = (cpu - last_cpu) / dt * 100
            if lags:
                baseline = min(lags) if baseline is None else min(baseline, min(lags))
                p50, mx = statistics.median(lags), max(lags)
                excess = p50 - baseline
            else:
                p50 = mx = excess = float("nan")
            flag = "  FALLING BEHIND" if excess > EXCESS_WARN_S else ""
            print(
                f"[stats] t={now - start:5.0f}s rate={rate:6.1f} msg/s cpu={cpu_pct:5.1f}% "
                f"lag p50={p50:6.2f}s max={mx:6.2f}s excess={excess:6.2f}s "
                f"disc={state['disconnects']}{flag}",
                flush=True,
            )
            rows.append((rate, cpu_pct, excess))
            last_t, last_count, last_cpu = now, count, cpu
    except KeyboardInterrupt:
        print("\ninterrupted", flush=True)
    finally:
        state["stopping"] = True
        client.loop_stop()
        client.disconnect()

    if not rows:
        return
    total_s = time.monotonic() - start
    avg_rate = state["count"] / total_s
    max_excess = max(
        (r[2] for r in rows if r[2] == r[2]), default=float("nan")
    )  # skip NaN
    print("\n=== summary ===")
    print(
        f"messages      {state['count']:,} in {total_s:.0f}s  (avg {avg_rate:.1f} msg/s)"
    )
    print(f"disconnects   {state['disconnects']}   bad samples {state['bad']}")
    print(f"max cpu       {max(r[1] for r in rows):.1f}%")
    print(f"max excess    {max_excess:.2f}s  (lag p50 above baseline {baseline:.2f}s)")
    if avg_rate < MIN_RATE:
        print("verdict       INCONCLUSIVE: load too low, rerun at a busier time")
    elif max_excess > EXCESS_WARN_S or state["disconnects"]:
        print("verdict       lag/disconnects even with counting-only -> NETWORK side")
    else:
        print(
            "verdict       no lag with counting-only -> capture_sample.py PROCESSING is the bottleneck"
        )


if __name__ == "__main__":
    main()
