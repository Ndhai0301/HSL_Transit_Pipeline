# gtfs_mini: a tiny GTFS feed for tests/test_gtfs_*.py

Real rows copied from the HSL feed of 2026-11-24 (samples/gtfs/dl_20261124), so the
quirks of the real feed come along:

- stop_times.txt starts with a UTF-8 BOM, like the real file.
- Trip 1002_20261120_IP_1_2401 runs after midnight (24:01:00 .. 24:24:00). Only its
  stop_sequence 1, 2, 10 and 18 are kept, out of order: compared as text, "2" would be
  the last stop and "10" would come before "2".
- Its rows are interleaved with trip 1001_20261120_Ke_1_0537 (sequence 2 before 1).
- stops.txt keeps stop 1010107 with parent_station " " (one space), as in the feed.

Expected raw_gtfs.trip_start:

| trip_id                 | first_stop_id | first_departure | last_stop_id | last_arrival | n_stops |
|-------------------------|---------------|-----------------|--------------|--------------|---------|
| 1002_20261120_IP_1_2401 | 1090416       | 24:01:00        | 1173433      | 24:24:00     | 4       |
| 1001_20261120_Ke_1_0537 | 1050417       | 05:37:00        | 1050416      | 05:38:00     | 2       |
