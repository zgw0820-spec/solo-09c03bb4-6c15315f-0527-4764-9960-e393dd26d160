"""Replica recovery for magic v2 log segments.

Recovery is deliberately narrow and auditable:

* Only a half-written **tail** is trimmed: either fewer than 61 bytes remain
  (the batch header was not fully written) or a structurally legal batch
  header declares a batch whose payload never fully arrived.
* Nothing else is repaired.  A bad magic, CRC mismatch, offset regression,
  malformed record, unsupported codec, bogus out-of-bounds header, ... is
  reported with batch number, offset and reason, and the source file is left
  byte-for-byte untouched.
* With an optional, increasing leader-epoch start-offset table (the new
  leader's epoch history), the log is truncated from the first batch whose
  ``partitionLeaderEpoch`` disagrees with the epoch that governs its base
  offset.  An offset belongs to the last table entry whose start offset is
  <= that offset.
* An optional catch-up ``.log`` is then appended: a batch at an already
  present offset with identical bytes is skipped, every new batch must have
  a strictly increasing offset, must be structurally legal in the original
  encoding, and must agree with the epoch table.  Any conflict aborts the
  whole recovery before the source is touched.
* After a successful write the segment is re-parsed, so transaction groups
  and per-producer maximum epochs are recomputed from the surviving data.

The plan is built and validated completely before anything is written; the
caller writes a sibling ``*.tmp`` file and atomically replaces the source.
"""

import os

from . import codec
from .segment import (SegmentView,
                      REASON_TRUNCATED, REASON_OUT_OF_BOUNDS)
from .codec import (HEADER_SIZE, LENGTH_DELTA, MAX_BATCH_BYTES,
                    SUPPORTED_COMPRESSION)

# Reasons reported by a refused recovery.
REASON_HALF_HEADER = "HALF_WRITTEN_HEADER"
REASON_HALF_BATCH = "HALF_WRITTEN_BATCH"
REASON_LEADER_EPOCH = "LEADER_EPOCH_MISMATCH"
REASON_CATCHUP_OFFSET = "CATCHUP_OFFSET_REGRESSION"
REASON_CATCHUP_CONTENT = "CATCHUP_CONTENT_CONFLICT"
REASON_CATCHUP_EPOCH = "CATCHUP_LEADER_EPOCH_MISMATCH"

COPY_CHUNK = 1024 * 1024


class RecoveryError(Exception):
    """A recovery was refused; the source is guaranteed to be unchanged."""

    def __init__(self, reason, message, *, batch_index=None, offset=None,
                 position=None):
        super().__init__(message)
        self.reason = reason
        self.message = message
        self.batch_index = batch_index
        self.offset = offset
        self.position = position

    def to_dict(self):
        return {
            "reason": self.reason,
            "message": str(self.message),
            "batch_index": self.batch_index,
            "offset": self.offset,
            "position": self.position,
        }


# ---------------------------------------------------------------------------
# Leader epoch table
# ---------------------------------------------------------------------------

def parse_epoch_table(raw):
    """Validate an optional leader-epoch table into ``[(start, epoch)]``.

    Input may be a list of ``[start_offset, leader_epoch]`` pairs or a list
    of ``{"start_offset": ..., "leader_epoch": ...}`` objects.  Start
    offsets must strictly increase; epochs must be non-decreasing.
    """
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)):
        raise ValueError("leader_epochs must be a list of pairs")
    table = []
    for pos, entry in enumerate(raw):
        if isinstance(entry, dict):
            try:
                start = int(entry["start_offset"])
                epoch = int(entry["leader_epoch"])
            except (KeyError, TypeError, ValueError):
                raise ValueError(
                    "leader_epochs[%d] must contain integer start_offset "
                    "and leader_epoch" % pos)
        elif isinstance(entry, (list, tuple)) and len(entry) == 2:
            start, epoch = int(entry[0]), int(entry[1])
        else:
            raise ValueError(
                "leader_epochs[%d] must be a [start_offset, epoch] pair"
                % pos)
        if start < 0:
            raise ValueError("leader_epochs[%d] start_offset must be >= 0"
                             % pos)
        if epoch < 0:
            raise ValueError("leader_epochs[%d] leader_epoch must be >= 0"
                             % pos)
        if table:
            prev_start, prev_epoch = table[-1]
            if start <= prev_start:
                raise ValueError(
                    "leader_epochs start offsets must strictly increase "
                    "(%d after %d)" % (start, prev_start))
            if epoch < prev_epoch:
                raise ValueError(
                    "leader_epochs values must be non-decreasing "
                    "(%d after %d)" % (epoch, prev_epoch))
        table.append((start, epoch))
    return table


def expected_epoch(table, offset):
    """Epoch governing *offset*: last entry whose start is <= offset."""
    found = None
    lo, hi = 0, len(table)
    while lo < hi:
        mid = (lo + hi) // 2
        if table[mid][0] <= offset:
            found = table[mid][1]
            lo = mid + 1
        else:
            hi = mid
    return found


# ---------------------------------------------------------------------------
# Tail plausibility
# ---------------------------------------------------------------------------

def _header_is_plausible(buf, pos, previous_base_offset):
    """True when the 61-byte header at *pos* looks like a real batch.

    Used only for an out-of-bounds tail: a half-written batch must have a
    legal header, otherwise the log is corrupt and must not be trimmed.
    """
    if pos + HEADER_SIZE > len(buf):
        return False
    try:
        header = codec.header_values(buf, pos)
    except codec.CodecError:
        return False
    total = header["length"] + LENGTH_DELTA
    if header["magic"] != codec.MAGIC_V2:
        return False
    if total < HEADER_SIZE or total > MAX_BATCH_BYTES:
        return False
    if header["attributes"] & codec.ATTR_COMPRESSION_MASK not in \
            SUPPORTED_COMPRESSION:
        return False
    if header["last_offset_delta"] < 0:
        return False
    if header["records_count"] < 1:
        return False
    if header["base_offset"] < 0:
        return False
    if previous_base_offset is not None and \
            header["base_offset"] <= previous_base_offset:
        return False
    return True


# ---------------------------------------------------------------------------
# Recovery plan
# ---------------------------------------------------------------------------

class RecoveryPlan:
    def __init__(self, source_view):
        self.view = source_view
        self.end = source_view.file_size
        self.truncation = None
        self.adopted = []            # list of raw batch bytes
        self.adopted_bytes = 0
        self.duplicates = []         # [{"batch_index", "base_offset"}]
        self.catchup_info = None
        self.epoch_table = []
        self._kept_by_offset = {}    # base offset -> raw bytes (kept prefix)
        self._closed = False

    # -- public ---------------------------------------------------------
    @property
    def changed(self):
        return self.truncation is not None or bool(self.adopted)

    @property
    def truncation_base_offset(self):
        if not self.truncation:
            return None
        return self.truncation.get("base_offset")

    def report(self):
        truncation = None
        if self.truncation is not None:
            truncation = dict(self.truncation)
        return {
            "changed": self.changed,
            "truncated_bytes": self.view.file_size - self.end,
            "truncation": truncation,
            "adopted_batches": len(self.adopted),
            "adopted_bytes": self.adopted_bytes,
            "skipped_duplicates": list(self.duplicates),
            "catchup": self.catchup_info,
            "epoch_table": [list(e) for e in self.epoch_table],
        }

    def write(self, output_path):
        """Write prefix + adopted batches to *output_path* (no fsync here)."""
        buf = self.view.buf
        with open(output_path, "wb") as out:
            pos = 0
            while pos < self.end:
                chunk = bytes(buf[pos:min(pos + COPY_CHUNK, self.end)])
                out.write(chunk)
                pos += len(chunk)
            for raw in self.adopted:
                out.write(raw)
            out.flush()
            os.fsync(out.fileno())

    def close(self):
        if not self._closed:
            self._closed = True
            self.view.close()


def _truncate_tail(view):
    """Return ``(end, truncation_dict)`` for a repairable tail, else raise.

    ``view`` must have a fatal error; only half-written tails qualify.
    """
    fatal = view.fatal
    reason = fatal.get("reason")
    pos = fatal.get("position")
    if pos is None:
        raise RecoveryError(reason, fatal.get("message", "parse failure"),
                            batch_index=fatal.get("batch_index"),
                            offset=fatal.get("offset"))
    if reason == REASON_TRUNCATED:
        # Fewer than 61 bytes remained: the batch header itself is short.
        return pos, {
            "reason": REASON_HALF_HEADER,
            "message": fatal.get("message"),
            "position": pos,
            "batch_index": fatal.get("batch_index"),
            "base_offset": None,
            "complete_batches_dropped": 0,
        }
    if reason == REASON_OUT_OF_BOUNDS:
        previous = view.batches[-1].base_offset if view.batches else None
        if not _header_is_plausible(view.buf, pos, previous):
            raise RecoveryError(
                reason,
                "batch header at byte %d is not a legal partial batch; "
                "refusing to trim (%s)" % (pos, fatal.get("message")),
                batch_index=fatal.get("batch_index"),
                offset=fatal.get("offset"), position=pos)
        return pos, {
            "reason": REASON_HALF_BATCH,
            "message": fatal.get("message"),
            "position": pos,
            "batch_index": fatal.get("batch_index"),
            "base_offset": None,
            "complete_batches_dropped": 0,
        }
    # Any other fatal problem is corruption, not a half-written tail.
    raise RecoveryError(
        reason, fatal.get("message", "segment is corrupt"),
        batch_index=fatal.get("batch_index"),
        offset=fatal.get("offset"), position=pos)


def _apply_epoch_truncation(view, end, table):
    """Find the first epoch mismatch before *end*; return new end + info."""
    if not table:
        return end, None
    for idx, batch in enumerate(view.batches):
        if batch.file_start >= end:
            break
        expected = expected_epoch(table, batch.base_offset)
        if expected is None:
            continue
        if batch.leader_epoch != expected:
            return batch.file_start, {
                "reason": REASON_LEADER_EPOCH,
                "message": ("batch %d at offset %d has leaderEpoch %d but "
                            "the epoch table requires %d"
                            % (idx, batch.base_offset,
                               batch.leader_epoch, expected)),
                "position": batch.file_start,
                "batch_index": idx,
                "base_offset": batch.base_offset,
                "expected_leader_epoch": expected,
                "actual_leader_epoch": batch.leader_epoch,
            }
    return end, None


def _plan_adoption(view, end, table, catchup_bytes):
    """Validate and collect catch-up batches; raise on any conflict."""
    if catchup_bytes is None:
        return [], [], None
    if isinstance(catchup_bytes, bytearray):
        catchup_bytes = bytes(catchup_bytes)
    if not isinstance(catchup_bytes, (bytes, memoryview)):
        raise ValueError("catchup must be raw bytes")
    catchup_bytes = bytes(catchup_bytes)
    if len(catchup_bytes) == 0:
        raise RecoveryError("EMPTY_SEGMENT",
                            "catch-up .log is empty; nothing to adopt")
    catchup = SegmentView(bytes_data=catchup_bytes).parse()
    try:
        if catchup.fatal is not None:
            raise RecoveryError(
                catchup.fatal.get("reason"),
                "catch-up log is not usable: %s"
                % catchup.fatal.get("message"),
                batch_index=catchup.fatal.get("batch_index"),
                offset=catchup.fatal.get("offset"),
                position=catchup.fatal.get("position"))
        kept = {}
        for batch in view.batches:
            if batch.file_start >= end:
                break
            kept[batch.base_offset] = batch.raw_bytes
        last_base = max(kept) if kept else None

        adopted = []
        duplicates = []
        for idx, batch in enumerate(catchup.batches):
            raw = batch.raw_bytes
            existing = kept.get(batch.base_offset)
            if existing is not None:
                if existing == raw:
                    duplicates.append({"batch_index": idx,
                                       "base_offset": batch.base_offset})
                    continue
                raise RecoveryError(
                    REASON_CATCHUP_CONTENT,
                    "catch-up batch %d at offset %d collides with an "
                    "already present batch that has different bytes"
                    % (idx, batch.base_offset),
                    batch_index=idx, offset=batch.base_offset,
                    position=batch.file_start)
            previous = adopted[-1][0] if adopted else last_base
            if previous is not None and batch.base_offset <= previous:
                raise RecoveryError(
                    REASON_CATCHUP_OFFSET,
                    "catch-up batch %d at offset %d is not after the last "
                    "kept offset %d"
                    % (idx, batch.base_offset, previous),
                    batch_index=idx, offset=batch.base_offset,
                    position=batch.file_start)
            if table:
                expected = expected_epoch(table, batch.base_offset)
                if expected is not None and \
                        batch.leader_epoch != expected:
                    raise RecoveryError(
                        REASON_CATCHUP_EPOCH,
                        "catch-up batch %d at offset %d has leaderEpoch %d "
                        "but the epoch table requires %d"
                        % (idx, batch.base_offset, batch.leader_epoch,
                           expected),
                        batch_index=idx, offset=batch.base_offset,
                        position=batch.file_start)
            adopted.append((batch.base_offset, raw))
        info = {
            "batch_count": len(catchup.batches),
            "bytes": len(catchup_bytes),
            "adopted_batches": len(adopted),
            "skipped_duplicates": len(duplicates),
        }
        return [raw for _off, raw in adopted], duplicates, info
    finally:
        catchup.close()


def plan_recovery(source_path=None, source_bytes=None, epoch_table=None,
                  catchup_bytes=None):
    """Validate a recovery and return a :class:`RecoveryPlan`.

    Raises :class:`RecoveryError` when the log cannot be recovered by the
    permitted rules.  Raises :class:`ValueError` for bad input arguments.
    """
    table = parse_epoch_table(epoch_table)
    if source_bytes is not None:
        view = SegmentView(bytes_data=bytes(source_bytes)).parse()
    elif source_path is not None:
        view = SegmentView(path=source_path).parse()
    else:
        raise ValueError("source_path or source_bytes is required")
    try:
        end = view.file_size
        truncation = None
        if view.fatal is not None:
            end, truncation = _truncate_tail(view)
        end, epoch_trunc = _apply_epoch_truncation(view, end, table)
        if epoch_trunc is not None:
            truncation = epoch_trunc
        if truncation is not None:
            dropped = [b for b in view.batches if b.file_start >= end]
            truncation["complete_batches_dropped"] = len(dropped)
            if dropped:
                # The first removed complete batch fixes the rollback point.
                truncation["base_offset"] = dropped[0].base_offset
            elif "base_offset" not in truncation:
                truncation["base_offset"] = None
        adopted, duplicates, catchup_info = _plan_adoption(
            view, end, table, catchup_bytes)
        plan = RecoveryPlan(view)
        plan.end = end
        plan.truncation = truncation
        plan.adopted = adopted
        plan.adopted_bytes = sum(len(raw) for raw in adopted)
        plan.duplicates = duplicates
        plan.catchup_info = catchup_info
        plan.epoch_table = table
        return plan
    except Exception:
        view.close()
        raise
