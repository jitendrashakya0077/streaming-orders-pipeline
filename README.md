# Streaming orders pipeline

An event-time streaming pipeline over synthetic retail order events: Kafka-style
arrivals, PySpark Structured Streaming, watermarks, windowed aggregation and a
dead-letter path.

It runs locally with no broker and no cloud account. `replay_arrivals` feeds a
directory of arrival files in as one micro-batch each, which is the same thing a
consumer group does with a partition, just without the infrastructure.

Everything here is generated data. Nothing came from an employer or a customer.

## Run it

```bash
pip install -r requirements.txt -r requirements-dev.txt   # needs Java 11 or 17
make test                                                 # 17 tests
make demo
```

`make demo` generates five arrival files, replays them one at a time, and prints
what was published:

```
$ python -m stream_pipeline.cli generate --out-dir data/arrivals
wrote 5 arrival files, 44 events, to data/arrivals
  arrival_01.jsonl: 8 events
  arrival_02.jsonl: 8 events
  arrival_03.jsonl: 11 events
  arrival_04.jsonl: 8 events
  arrival_05.jsonl: 9 events

$ python -m stream_pipeline.cli run --replay --arrivals data/arrivals \
      --input data/staging --output data/warehouse
replayed 5 arrival files one batch at a time

$ python -m stream_pipeline.cli verify --output data/warehouse
window rows: 8
window_start  window_end  region   orders     gross
11:55         12:00       north         1    237.29
11:55         12:00       south         1    263.86
12:00         12:05       east          4    717.27
12:00         12:05       south         3    519.26
12:00         12:05       west          3    297.06
12:05         12:10       east          1    234.03
12:05         12:10       north         2    269.56
12:05         12:10       south         5    379.74
content checksum: 882aba7381002c0c
total orders: 20
total gross:  2918.07
running totals: {"east": {"gross": 2628.92, "latest_event_time": "2026-12-18 12:23:27", "orders": 12}, "north": {"gross": 2009.01, "latest_event_time": "2026-12-18 12:23:00", "orders": 9}, "south": {"gross": 1529.03, "latest_event_time": "2026-12-18 12:17:54", "orders": 12}, "west": {"gross": 1198.83, "latest_event_time": "2026-12-18 12:22:01", "orders": 9}}
dead letter rows: 1
```

Read those numbers carefully, because the gap between them is the whole point.
44 events were generated. 42 reached the running totals: one was a re-delivered
duplicate, one arrived past the watermark, and one line was truncated. Only 20
of the 42 have been published as windows, because a window is published only
once the watermark has passed its end and the last few are still open.

## The design, and why

**Event time, not ingest time.** `event_time` is when the order happened;
`ingested_at` is when the loader first saw it. Every window and the watermark use
`event_time` only. This is the decision that makes a late correction land in the
right window instead of the window that happened to be current when it arrived.
The tradeoff: a producer with a broken clock can push the watermark backwards
into nonsense, so a real feed needs a bound on how far ahead an event may claim
to be.

**An explicit schema, and a dead-letter sink.** The schema is declared, not
inferred. A streaming source cannot sample the dataset first, and one file with
`amount` as a string would quietly poison every aggregate downstream. A line
that is not valid JSON, or that is missing a field the pipeline needs, is
rejected with a reason and written to its own sink rather than crashing the
query or disappearing. The tradeoff: a schema change upstream now means a
restart with a new schema, and this job will not pick up a new column on its
own.

**The watermark is a lateness budget, not a clock.** `watermark = newest event
time seen − allowed lateness`. An event older than that is dropped; a window is
published once its end is at or before the watermark. Ten minutes of lateness
means the pipeline will wait ten minutes for a correction, and no longer. Every
minute of that budget buys correctness at the cost of latency, and it is the
single number to tune.

**Deduplicate inside the watermark.** Upstream producers are at-least-once, so
the same `event_id` arrives twice. `dropDuplicatesWithinWatermark` remembers ids
only while they are still inside the watermark, so dedupe state is bounded by
the lateness budget rather than growing with the stream. The tradeoff is real: a
duplicate that arrives later than the watermark is not recognised as one, which
is the honest limit of a streaming dedupe without a durable key store.

**Append mode, so a published row is final.** The windowed query runs in append
mode. A row that reaches the warehouse is complete and will never be revised.
That is what makes the sink cheap to read and safe to build on. The tradeoff is
the latency above: consumers see a window late rather than early and wrong.

**Three queries, one source, three checkpoints.** Spark fixes the output mode
per query, and the three outputs genuinely want different guarantees, so they
are three queries rather than one bent to fit:

| query | output mode | sink | why |
| --- | --- | --- | --- |
| `windowed_orders` | append | Parquet | final rows only, partitioned by window |
| `running_totals` | update | JSON snapshot | a cumulative total that needs the state |
| `dead_letter` | append | JSON | rejected rows with a reason, never dropped |

Each has its own checkpoint, so a restart resumes from the offset log instead of
replaying the source.

**Arrival order is not yours.** A file source hands over a directory in an order
the job does not control, and that order decides how the watermark advances.
This was not a theory: the first version of the demo produced different numbers
depending on which file the source listed first. `replay_arrivals` therefore
copies one arrival file in at a time, so a demo and a test see the same sequence
every run. A real Kafka partition gives that order for free; a directory does
not.

## What is deliberately imperfect

- **The running-total snapshot is not exactly-once.** It is a `foreachBatch` that
  merges the batch into a JSON file on the driver. If a batch were retried after
  a partial write, that region could be counted twice. The windowed Parquet sink
  is protected by the checkpoint; this one is not. A real deployment writes to a
  table with a transactional merge (Delta, Iceberg, Hudi) keyed by region.
- **The running total's state grows without bound.** It is a `groupBy` with no
  window, so Spark never expires it. Fine for four regions, wrong for a key with
  high cardinality. The fix is to window it, or to snapshot and reset.
- **A silent source stalls every window.** The watermark only advances when an
  event arrives. If the feed stops, open windows stay open forever and the sink
  goes quiet. Production needs an alert on watermark lag, not just on job
  failure.
- **The file sink is not partitioned on write.** It writes one directory. At
  scale you would partition by window date and compact small files.
- **Local mode only.** `local[2]`, one driver, no cluster, no shuffle tuning.
- **The schema has no evolution story.** A new field needs a new schema and a
  restart; the file source cannot add a column mid-stream.

## What a real deployment adds

Kafka (or Kinesis) as the source with one partition per region, and
`maxOffsetsPerTrigger` instead of `maxFilesPerTrigger`. A schema registry so the
contract is enforced at the producer rather than hoped for at the consumer.
Delta or Iceberg as the sink for transactional, idempotent writes. Checkpoints
on durable storage, not the local disk. Metrics on watermark lag, batch
duration, and dead-letter rate, with an alert on the first and the last.
Restart and rebalance behaviour tested, not assumed.

None of that changes the shape of the job above. It changes what it is standing
on.

## Tests

17 tests, and the ones worth reading:

| test | what it proves |
| --- | --- |
| `test_event_past_the_watermark_is_dropped` | a correction 25 minutes late opens no window and appears in no total |
| `test_late_event_inside_watermark_lands_in_its_own_window` | a correction 8 minutes late lands in the window its event time belongs to |
| `test_window_is_not_published_before_the_watermark_passes_it` | append mode waits for the watermark, and a window closing exactly on it is published |
| `test_stateful_running_total_is_cumulative_across_batches` | the aggregation state survives across micro-batches |
| `test_unparseable_line_goes_to_the_dead_letter_sink` | a truncated line is rejected with a reason and does not kill the query |
| `test_rerun_with_no_new_data_changes_nothing` | a restart with no new files republishes nothing |
| `test_new_arrival_after_restart_continues_from_the_checkpoint` | a restart resumes from the checkpoint and closes the window the new event made final |
| `test_watermark.py` | the rule itself, as pure functions, in milliseconds |

The end-to-end tests fix every timestamp explicitly. A watermark test that reads
the wall clock is a flaky test.

## Layout

```
src/stream_pipeline/
  schema.py      explicit schema, corrupt-record handling, dead-letter split
  watermark.py   the watermark rule as pure functions
  job.py         the three queries, the sink writers, arrival replay
  generator.py   seeded synthetic arrivals, including the awkward ones
  config.py      job configuration in one place
  cli.py         generate / run / verify
tests/           unit tests for the rule, end-to-end tests for Spark
docs/INTERVIEW_WALKTHROUGH.md
```

MIT licensed.
