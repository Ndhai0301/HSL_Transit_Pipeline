import json
from datetime import UTC, datetime
from pathlib import Path

from bridge.producer import sink_from_env
from bridge.record import build_record

FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures"


def main() -> None:

    sink = sink_from_env()

    for path in sorted(FIXTURES.glob("*.txt")):
        with path.open(encoding="utf-8") as f:
            for line in f:
                env = json.loads(line)
                record = build_record(
                    env["topic"],
                    env["payload"].encode("utf-8"),
                    datetime.fromisoformat(env["received_at"]),
                )
                sink.send(record)

    sink.send(build_record("/hfp/v2/not-a-vehicle", b"{}", datetime.now(UTC)))

    left = sink.flush(10)
    s = sink.stats
    print(
        f"queued={s.queued} delivered={s.delivered} failed={s.failed} "
        f"dropped={s.dropped_queue_full} still_pending={left}"
    )
    print(f"per topic: {dict(s.by_topic)}")
    if sink.last_error:
        print(f"last error: {sink.last_error}")


if __name__ == "__main__":
    main()
