# Interview walkthrough

Notes for defending this repo. Each section has the question you will actually
be asked, the answer to give, and the trap to avoid.

Read this before the repo goes in front of anyone.

---

## 1. "Walk me through what happens to an event."

**The answer.** It lands as a line of JSON in the arrival directory. The job
reads it with an explicit schema, so a line that is not valid JSON, or that is
missing a field I depend on, is split off with a reason and written to the
dead-letter sink. A valid event gets deduplicated on `event_id` inside the
watermark, then it is assigned to a five-minute tumbling window on `event_time`
and aggregated with the region. When the watermark passes the end of that
window, the row is written to Parquet and never changes again. A second query
keeps a running total per region, and that one is updated rather than appended.

**The trap.** Describing it as a script that processes files. It is three
queries with three different output modes, and the interesting part is why they
are different.

---

## 2. "Why event time and not processing time?"

**The answer.** Because processing time answers the wrong question. If I window
on when the loader saw the event, a correction that arrives eight minutes late
lands in the wrong window and the number for the original window stays wrong
forever. The business question is "how much was ordered between 12:00 and
12:05", and that is a property of the event, not of my pipeline. Both columns
are in the schema; only `event_time` is allowed near the window.

**The trap.** Saying event time is "more accurate" and stopping. The honest
version is that event time costs you latency, because you cannot publish a
window until you are willing to declare it closed.

---

## 3. "How do you choose the watermark?"

**The answer.** It is a lateness budget, and it is a product decision as much as
an engineering one. Ten minutes here means the pipeline waits ten minutes for a
correction and then drops anything older. The way I would set it for real is to
measure the arrival delay distribution for a week and pick a percentile, then
check what the tail costs. Every minute of budget is a minute of added latency
and more state held per key.

**The trap.** Claiming a large watermark is safer. It is only safer for
correctness; it is worse for latency and for state size, and it does not help at
all if the source is dead.

---

## 4. "What happens to a duplicate?"

**The answer.** Upstream is at-least-once, so the same `event_id` can arrive
twice. I deduplicate on `event_id` with `dropDuplicatesWithinWatermark`, which
remembers ids only while they are inside the watermark. That bounds the dedupe
state by the lateness budget instead of letting it grow with the stream. In the
demo, one of the 44 events is a deliberate re-delivery and it is counted once.

**The trap.** Promising exactly-once. A duplicate that arrives after the
watermark has moved past it is not recognised as a duplicate, and I say so in
the README. Real exactly-once needs a durable key store or an idempotent sink
keyed by event id.

---

## 5. "What if a late event arrives after its window was published?"

**The answer.** It is dropped, and that is the deal I made when I chose append
mode. The window was published because the watermark said no event older than
that could still be coming. There is a test for exactly this: an event 25
minutes late opens no window and appears in no total. If the business needed
that event to be reflected, the design changes: you keep the window open longer,
or you publish revisions and let the reader take the latest version.

**The trap.** Saying it "gets merged in". In append mode it does not, and being
vague here is the fastest way to look like you did not build it.

---

## 6. "Why three queries instead of one job?"

**The answer.** Spark fixes the output mode per query, and the three outputs
want different guarantees. The windowed aggregate wants append, because a
published row should be final. The running total wants update, because it is a
running state. The dead-letter sink just appends. Each has its own checkpoint,
so a restart resumes from the offset log. Bending one query to serve all three
would have meant giving up finality on the windowed output.

**The trap.** Saying "separation of concerns" as if that were a reason. The
reason is mechanical: the output mode is per query.

---

## 7. "How do you know it is correct?"

**The answer.** The end-to-end tests pin the timeline and assert the arithmetic.
Two arrivals put the watermark at 12:00, a correction at 12:05 is inside the
budget and lands in its own window, a correction at 11:20 is past it and is
dropped, and a window ending at 12:15 is still open. There is also a test that a
restart with no new files republishes nothing, and one that a restart with a new
file closes the window that file made final. The watermark rule itself is a
handful of pure functions tested in milliseconds, so a change to the rule fails
fast without starting Spark.

**The trap.** Quoting row counts without saying what they should have been. Say
the number and the reason it is that number.

---

## 8. "What breaks at ten times the data?"

**The answer.** Three things, in order. First, the file source and
`maxFilesPerTrigger`: a directory listing does not scale, and I would move to
Kafka with `maxOffsetsPerTrigger` per partition. Second, the running-total
query, whose state never expires because it has no window; at high cardinality
that state is the job. Third, small files: one Parquet directory with a file per
micro-batch becomes a compaction problem, so I would partition on write and
compact.

**The trap.** Answering "it scales horizontally". Nothing in this repo scales
horizontally, and admitting that is more convincing than implying otherwise.

---

## 9. "What would you change about this?"

**The answer.** Two things I would fix first, and both are written down in the
README as known. The running-total snapshot is a `foreachBatch` that merges into
a JSON file on the driver, so a retried batch could double-count a region; that
should be a transactional merge into a Delta or Iceberg table keyed by region.
And the pipeline has no story for a schema change: a new field needs a new
schema and a restart, where a registry would let me evolve it deliberately.

**The trap.** Claiming there is nothing you would change. Every reviewer knows
better, and the README already says what is imperfect, so contradicting it is
worse than the imperfection.
