# CDC from Postgres to Delta, in the right order

A sanitized rebuild of the Kafka/Debezium pattern I use at work, with sample customers data instead of anything real.

The failure mode I design around is simple to describe. A customer gets deleted in the source database at 14:00. An update to that same customer, made at 13:30, reaches the lakehouse at 15:00 because a connector restarted or a partition lagged. Apply events in arrival order and the customer comes back to life. Nobody gets an error. The table is just quietly wrong, and it stays wrong until someone compares counts against the source.

Everything in this repo exists to make that impossible.

## The one rule

Every row in the target table carries `_lsn`, the log sequence number of the last change applied to it. An incoming event only changes a row if its LSN is higher.

```sql
WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
```

That single condition handles late events, duplicate delivery, a replayed topic, and a connector that restarts from an old offset. Deletes stay in the table as tombstone rows with `_deleted = true`, because a late update needs something to lose against. Physically removing the row is the mistake — once it's gone, the next old event looks like a fresh insert.

LSN rather than timestamp, too. Two changes can share a millisecond, and source server clocks drift. The LSN is the database's own opinion about what happened first.

## Things I deliberately didn't do

**No watermark.** Watermarks drop late data, which is exactly right for windowed aggregates and exactly wrong here. A delete that arrives an hour late still has to delete something. Interviewers sometimes expect a watermark in any streaming job; this is the case where I'd argue against it.

**No fixed schema for the row image.** `streaming_job.py` pulls fields out with `get_json_object` one at a time instead of declaring a `StructType` for `after`. With a struct, one upstream type change makes `from_json` return null for the whole row. Reading fields separately means a type change breaks one column and a new column is a non-event.

**No automatic schema evolution.** Delta would happily add new columns for me. I don't let it. `new_columns()` reports what showed up — the sample data has a `loyalty_tier` appearing partway through — and a human decides what it means before it reaches Silver. Columns that arrive without anyone deciding anything are how you end up with `cust_status_2`.

**`failOnDataLoss` stays true.** If the job is down long enough for Kafka to expire offsets, I'd rather it fail than skip ahead and silently miss deletes.

## What's in here

- `src/debezium.py` — envelope parsing and the ordering rules, in plain Python with no Spark import. `apply_to()` is a reference version of the merge; it's much easier to test the rules there than inside a streaming query.
- `src/streaming_job.py` — the Structured Streaming job that does the same thing in Delta SQL, one micro-batch at a time. Events without a key or an LSN go to a dead-letter table with the raw payload, since an event I can't order is an event I can't apply safely.
- `config/debezium-postgres.json` — connector config with credentials as environment variables. `tombstones.on.delete` is off, and decimals come through as strings so nothing loses precision in JSON.
- `sample_data/events.jsonl` — six events that cover the awkward cases: a snapshot read, a normal update, a delete, a late update that predates that delete, and a new column.

One source-side setting matters more than anything in the code: the table needs `REPLICA IDENTITY FULL`, or deletes arrive with an empty `before` image and there's no key to delete by. The parser raises rather than guessing when that happens.

## Tests

```bash
python -m unittest discover -s tests
```

They cover the cases above, including replaying the whole topic and checking nothing changes. The streaming job itself needs Kafka and Delta, so it isn't covered here — I'd rather say that plainly than ship a mock that only proves the mock works.

## Still missing

Truncate handling. The parser recognises the `t` op but the job doesn't act on it, mostly because I've never wanted a pipeline to empty a Silver table on its own authority. If a source team truncates and reloads, I want a human in that loop.

I also haven't added a periodic reconciliation against the source — a daily count and checksum comparison. The LSN guard makes the stream safe to replay, but "safe to replay" isn't the same as "provably complete," and reconciliation is the part that would actually catch a connector that dropped a partition.
