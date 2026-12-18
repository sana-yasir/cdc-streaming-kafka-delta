"""Reading Debezium change events, and deciding which ones still count.

The whole difficulty of CDC lives in this file. Events arrive out of order,
they arrive twice, and a delete can show up before the update that preceded
it in the source database. If you apply them in arrival order you get a
table that's wrong in ways nobody notices for weeks.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

# Debezium op codes. 'r' is the initial snapshot read, which people forget
# about until their first backfill does something strange.
OPS = {"c": "insert", "u": "update", "d": "delete", "r": "snapshot", "t": "truncate"}


@dataclass(frozen=True)
class ChangeEvent:
    table: str
    op: str
    key: dict
    before: dict | None
    after: dict | None
    lsn: int
    source_ts_ms: int
    transaction_id: str | None = None

    @property
    def is_delete(self) -> bool:
        return self.op == "d"

    @property
    def row(self) -> dict:
        """The row to write. For a delete that's the 'before' image, because
        'after' is null and we still need the key."""
        return self.before if self.is_delete else (self.after or {})


def parse_event(raw: str | dict, key_columns: list[str]) -> ChangeEvent | None:
    """Parse one Debezium envelope. Returns None for tombstones.

    Kafka tombstones (null value, used for log compaction) come through the
    same topic as real deletes. Treating a tombstone as a delete is a
    classic way to lose rows you didn't mean to lose.
    """
    if raw is None or raw == "":
        return None
    envelope = json.loads(raw) if isinstance(raw, str) else raw
    # With schemas enabled Debezium wraps everything in {"schema":..., "payload":...}
    payload = envelope.get("payload", envelope)
    if payload is None:
        return None

    source = payload.get("source", {})
    op = payload["op"]
    if op not in OPS:
        raise ValueError(f"unknown Debezium op {op!r}")

    before, after = payload.get("before"), payload.get("after")
    image = before if op == "d" else after
    if image is None:
        # Happens when the source table isn't set to REPLICA IDENTITY FULL
        # and a delete arrives with nothing in 'before'. Better to fail
        # loudly here than to guess.
        raise ValueError(
            f"{OPS[op]} on {source.get('table')} has no row image; "
            "check REPLICA IDENTITY on the source table"
        )

    return ChangeEvent(
        table=source.get("table", "unknown"),
        op=op,
        key={c: image[c] for c in key_columns},
        before=before,
        after=after,
        lsn=int(source.get("lsn") or 0),
        source_ts_ms=int(source.get("ts_ms") or payload.get("ts_ms") or 0),
        transaction_id=source.get("txId"),
    )


def latest_per_key(events: list[ChangeEvent]) -> list[ChangeEvent]:
    """Collapse a batch to the newest event per key, by LSN.

    LSN, not timestamp. Two changes can share a millisecond, and clocks on
    source servers drift. The log sequence number is the database's own
    opinion about what happened first, so I take its word for it.

    Ties shouldn't happen, but a snapshot read and a live update can carry
    the same LSN during the initial load. The live event wins.
    """
    best: dict[tuple, ChangeEvent] = {}
    for event in events:
        key = tuple(sorted(event.key.items()))
        current = best.get(key)
        if current is None or _wins(event, current):
            best[key] = event
    return list(best.values())


def _wins(candidate: ChangeEvent, current: ChangeEvent) -> bool:
    if candidate.lsn != current.lsn:
        return candidate.lsn > current.lsn
    return current.op == "r" and candidate.op != "r"


def apply_to(state: dict[tuple, dict], events: list[ChangeEvent]) -> dict[tuple, dict]:
    """Reference implementation of the merge, in plain Python.

    streaming_job.py does the same thing in Delta SQL. I keep this version
    because the ordering rules are much easier to test here than in a
    streaming query, and because it documents the intent: an event only
    changes a row if its LSN is newer than the one already applied, and a
    delete leaves a tombstone behind so a late update can't resurrect it.
    """
    for event in latest_per_key(events):
        key = tuple(sorted(event.key.items()))
        existing = state.get(key)
        if existing and event.lsn <= existing["_lsn"]:
            continue  # late or duplicate delivery; the table is already ahead
        if event.is_delete:
            state[key] = {**event.key, "_lsn": event.lsn, "_deleted": True}
        else:
            state[key] = {**event.row, "_lsn": event.lsn, "_deleted": False}
    return state


def new_columns(events: list[ChangeEvent], known: list[str]) -> list[str]:
    """Columns showing up in the stream that the target table doesn't have.

    I surface these instead of auto-adding them. Delta can evolve the schema
    for you, but a column appearing in production without anyone deciding
    what it means is how you end up with `cust_status_2`.
    """
    seen: list[str] = []
    for event in events:
        for column in event.row:
            if column not in known and column not in seen:
                seen.append(column)
    return seen
