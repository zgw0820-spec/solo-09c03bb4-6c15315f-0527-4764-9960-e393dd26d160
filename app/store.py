"""In-memory registry of mounted partitions, snapshots and jobs.

Mounted source segments live under ``data/mounts``; compacted exports under
``data/jobs`` and immutable read-only snapshots under ``data/snapshots``.
Registry metadata (mounts, offsets, snapshots, jobs) is persisted to
``data/state.json`` so a restart keeps mounts, offsets and snapshots; stale
``*.tmp`` fragments from an interrupted write are removed on boot.

The registry is process-local and guarded by a lock so the HTTP threads
never observe half-applied state.  Crucially, an unmount, offset change,
compaction or recovery never touches an export or snapshot file that a
download is already streaming: each download targets its own path, and a
snapshot file is immutable until it is explicitly deleted.
"""

import base64
import json
import os
import shutil
import threading
import time
import uuid

from .segment import SegmentView
from .compaction import plan_compaction
from .recovery import plan_recovery

MAX_UPLOAD_BYTES = 64 * 1024 * 1024
STATE_FILE = "state.json"
SNAPSHOT_COMMITTED_LIMIT = 5000
SNAPSHOT_BATCH_LIMIT = 5000


def _b64(data):
    if data is None:
        return None
    return base64.b64encode(data).decode("ascii")


def _text(data):
    if data is None:
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _record_meta(rec):
    return {
        "offset": rec.offset,
        "timestamp": rec.timestamp,
        "key_b64": _b64(rec.key),
        "key_text": _text(rec.key),
        "value_b64": _b64(rec.value),
        "value_text": _text(rec.value),
        "tombstone": rec.value is None,
    }


def _batch_meta(view, batch):
    """Frozen per-batch metadata for a snapshot.

    Records are intentionally omitted: the snapshot keeps the parsed batch
    inventory (offsets, headers, visibility state, warnings) plus the
    committed key/value view, which bounds snapshot size independently of
    record payloads.
    """
    return {
        "index": view.batch_index(batch),
        "base_offset": batch.base_offset,
        "last_offset": batch.last_offset,
        "offset_delta": batch.last_offset_delta,
        "file_start": batch.file_start,
        "file_end": batch.file_end,
        "size_bytes": batch.file_end - batch.file_start,
        "magic": batch.magic,
        "crc": "0x%08x" % batch.crc,
        "attributes": batch.attributes,
        "compression": ("gzip" if batch.compression == 2
                        else "none" if batch.compression == 0
                        else "codec-%d" % batch.compression),
        "is_transactional": batch.is_transactional,
        "is_control": batch.is_control,
        "producer_id": batch.producer_id,
        "producer_epoch": batch.producer_epoch,
        "base_sequence": batch.base_sequence,
        "leader_epoch": batch.leader_epoch,
        "records_count": batch.records_count,
        "base_timestamp": batch.base_timestamp,
        "max_timestamp": batch.max_timestamp,
        "state": view.batch_state(batch),
        "warnings": view.warning_reasons_for(batch),
    }


class Job:
    def __init__(self, job_id, mount_id, group_id, upper_bound):
        self.id = job_id
        self.mount_id = mount_id
        self.group_id = group_id
        self.upper_bound = upper_bound
        self.status = "RUNNING"
        self.created_at = time.time()
        self.path = None
        self.size = 0
        self.plan = None
        self.error = None

    def to_dict(self):
        return {
            "id": self.id,
            "mount_id": self.mount_id,
            "group_id": self.group_id,
            "upper_bound": self.upper_bound,
            "status": self.status,
            "created_at": self.created_at,
            "size": self.size,
            "plan": self.plan,
            "error": self.error,
            "download_url": "/api/jobs/%s/download" % self.id,
        }

    def to_state(self):
        return {
            "id": self.id,
            "mount_id": self.mount_id,
            "group_id": self.group_id,
            "upper_bound": self.upper_bound,
            "status": self.status,
            "created_at": self.created_at,
            "size": self.size,
            "error": self.error,
        }

    @classmethod
    def from_state(cls, data):
        job = cls(data["id"], data.get("mount_id"),
                  data.get("group_id", "default"),
                  data.get("upper_bound"))
        job.status = data.get("status", "DONE")
        job.created_at = data.get("created_at", time.time())
        job.size = data.get("size", 0)
        job.error = data.get("error")
        return job


class Mount:
    def __init__(self, mount_id, source_path, original_name, view):
        self.id = mount_id
        self.source_path = source_path
        self.original_name = original_name
        self.view = view
        self.groups = {}          # group_id -> offset
        self.created_at = time.time()
        self.leader_epochs = []   # [(start_offset, epoch)] hint table

    def default_group(self):
        if "default" not in self.groups:
            # A healthy segment starts reading at the next offset; a
            # damaged one starts after the last fully parsed batch.
            self.groups["default"] = self.view.next_offset
        return self.groups["default"]

    def to_state(self):
        return {
            "original_name": self.original_name,
            "created_at": self.created_at,
            "groups": dict(self.groups),
            "leader_epochs": [list(e) for e in self.leader_epochs],
        }


class Snapshot:
    """An immutable, frozen view of one mount plus its source bytes."""

    def __init__(self, snapshot_id, mount_id, name, path, meta):
        self.id = snapshot_id
        self.mount_id = mount_id
        self.name = name
        self.path = path
        self.meta = meta
        self.created_at = meta.get("created_at", time.time())

    @property
    def size(self):
        try:
            return os.path.getsize(self.path)
        except OSError:
            return self.meta.get("file_size", 0)

    def to_dict(self, include_meta=False):
        data = {
            "id": self.id,
            "mount_id": self.mount_id,
            "name": self.name,
            "created_at": self.created_at,
            "size": self.size,
            "download_url": "/api/snapshots/%s/download" % self.id,
        }
        data.update({
            "summary": self.meta.get("summary"),
            "groups": self.meta.get("groups", {}),
            "leader_epochs": self.meta.get("leader_epochs", []),
        })
        if include_meta:
            data["transactions"] = self.meta.get("transactions", [])
            data["committed"] = self.meta.get("committed", [])
            data["max_producer_epoch"] = self.meta.get(
                "max_producer_epoch", {})
            data["committed_truncated"] = self.meta.get(
                "committed_truncated", False)
            data["batches"] = self.meta.get("batches", [])
            data["batches_truncated"] = self.meta.get(
                "batches_truncated", False)
        return data

    def to_state(self):
        state = {
            "id": self.id,
            "mount_id": self.mount_id,
            "name": self.name,
            "created_at": self.created_at,
            "path": os.path.basename(self.path),
        }
        state.update(self.meta)
        return state

    @classmethod
    def from_state(cls, data, snapshot_dir):
        meta = {k: v for k, v in data.items()
                if k not in ("id", "mount_id", "name", "path")}
        path = os.path.join(snapshot_dir, data["path"])
        return cls(data["id"], data.get("mount_id"), data.get("name", ""),
                   path, meta)


class Store:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.mount_dir = os.path.join(data_dir, "mounts")
        self.job_dir = os.path.join(data_dir, "jobs")
        self.upload_dir = os.path.join(data_dir, "uploads")
        self.snapshot_dir = os.path.join(data_dir, "snapshots")
        for d in (self.mount_dir, self.job_dir, self.upload_dir,
                  self.snapshot_dir):
            os.makedirs(d, exist_ok=True)
        self._mounts = {}
        self._jobs = {}
        self._snapshots = {}
        self._lock = threading.RLock()
        self._state_path = os.path.join(data_dir, STATE_FILE)
        self._cleanup_temp_files()
        self._load_state()

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------
    def _cleanup_temp_files(self):
        """Remove fragments left by an interrupted atomic write."""
        for directory in (self.mount_dir, self.job_dir, self.upload_dir,
                          self.snapshot_dir):
            try:
                names = os.listdir(directory)
            except OSError:
                continue
            for name in names:
                if name.endswith(".tmp"):
                    try:
                        os.remove(os.path.join(directory, name))
                    except OSError:
                        pass

    def _state_dict(self):
        return {
            "mounts": {m.id: m.to_state() for m in self._mounts.values()},
            "snapshots": {s.id: s.to_state()
                          for s in self._snapshots.values()},
            "jobs": {j.id: j.to_state() for j in self._jobs.values()},
        }

    def _persist_locked(self):
        data = json.dumps(self._state_dict(), ensure_ascii=False)
        tmp = self._state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._state_path)

    def _load_state(self):
        try:
            with open(self._state_path, "r", encoding="utf-8") as fh:
                state = json.load(fh)
        except (OSError, ValueError):
            return
        for mount_id, meta in (state.get("mounts") or {}).items():
            path = os.path.join(self.mount_dir, mount_id + ".log")
            if not os.path.exists(path):
                continue
            try:
                view = SegmentView(path=path).parse()
            except OSError:
                continue
            mount = Mount(mount_id, path, meta.get("original_name", mount_id),
                          view)
            mount.created_at = meta.get("created_at", mount.created_at)
            mount.groups = {str(k): int(v)
                            for k, v in (meta.get("groups") or {}).items()}
            mount.leader_epochs = [tuple(int(v) for v in pair)
                                   for pair in
                                   (meta.get("leader_epochs") or [])]
            mount.default_group()
            self._mounts[mount_id] = mount
        for snap_id, meta in (state.get("snapshots") or {}).items():
            snap = Snapshot.from_state(meta, self.snapshot_dir)
            if os.path.exists(snap.path):
                self._snapshots[snap_id] = snap
        for job_id, meta in (state.get("jobs") or {}).items():
            job = Job.from_state(meta)
            path = os.path.join(self.job_dir, job_id + ".log")
            if os.path.exists(path):
                job.path = path
                self._jobs[job_id] = job
            elif job.status == "DONE":
                continue

    # ------------------------------------------------------------------
    def list_samples(self, manifest):
        return manifest

    def stage_bytes(self, data, prefix="upload"):
        """Persist an uploaded/staged segment and return its path."""
        if len(data) > MAX_UPLOAD_BYTES:
            raise ValueError("upload exceeds %d byte limit"
                             % MAX_UPLOAD_BYTES)
        name = "%s-%d-%s.log" % (prefix, time.time_ns(),
                                 uuid.uuid4().hex[:8])
        path = os.path.join(self.upload_dir, name)
        with open(path, "wb") as fh:
            fh.write(data)
        return path

    def mount_from_path(self, path, original_name, mount_id=None):
        """Parse *path* and atomically publish a mount.

        The segment is copied into ``data/mounts`` first so the registry and
        every later recovery operate on the long-lived published file; the
        mount is only registered once parsing has completed.
        """
        with self._lock:
            mount_id = mount_id or "m-%s" % uuid.uuid4().hex[:10]
            published = os.path.join(self.mount_dir, mount_id + ".log")
            if os.path.abspath(path) != os.path.abspath(published):
                tmp = published + ".tmp"
                shutil.copyfile(path, tmp)
                os.replace(tmp, published)
            view = SegmentView(path=published).parse()
            mount = Mount(mount_id, published, original_name, view)
            mount.default_group()
            old = self._mounts.get(mount_id)
            self._mounts[mount_id] = mount
            if old is not None:
                try:
                    old.view.close()
                except OSError:
                    pass
            self._persist_locked()
            return mount

    def mount_sample(self, sample_path, sample_name, mount_id=None):
        return self.mount_from_path(sample_path, sample_name + ".log",
                                    mount_id=mount_id)

    def unmount(self, mount_id):
        with self._lock:
            mount = self._mounts.pop(mount_id, None)
            if mount is None:
                return False
            try:
                mount.view.close()
            except OSError:
                pass
            # Jobs/snapshots already exported keep their files; only the
            # source goes.
            try:
                os.remove(mount.source_path)
            except OSError:
                pass
            self._persist_locked()
            return True

    def get_mount(self, mount_id):
        with self._lock:
            return self._mounts.get(mount_id)

    def list_mounts(self):
        with self._lock:
            return list(self._mounts.values())

    # ------------------------------------------------------------------
    def set_group_offset(self, mount_id, group_id, offset):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if offset < 0:
                raise ValueError("offset must be >= 0")
            mount.groups[group_id] = offset
            self._persist_locked()
            return mount.groups[group_id]

    def get_group_offset(self, mount, group_id):
        with self._lock:
            return mount.groups.get(group_id, mount.default_group())

    def set_leader_epochs(self, mount_id, table):
        """Store the optional epoch hint table (validated on recovery)."""
        from .recovery import parse_epoch_table
        table = parse_epoch_table(table)
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            mount.leader_epochs = table
            self._persist_locked()
            return [list(e) for e in mount.leader_epochs]

    # ------------------------------------------------------------------
    # Snapshots
    # ------------------------------------------------------------------
    def create_snapshot(self, mount_id, name=None):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            view = mount.view
            snap_id = "s-%s" % uuid.uuid4().hex[:10]
            filename = snap_id + ".log"
            path = os.path.join(self.snapshot_dir, filename)
            tmp = path + ".tmp"
            with open(mount.source_path, "rb") as src, \
                    open(tmp, "wb") as dst:
                shutil.copyfileobj(src, dst, 1024 * 1024)
                dst.flush()
                os.fsync(dst.fileno())
            os.replace(tmp, path)

            committed = view.committed_kv()
            truncated = len(committed) > SNAPSHOT_COMMITTED_LIMIT
            batches = view.batches[:SNAPSHOT_BATCH_LIMIT]
            meta = {
                "created_at": time.time(),
                "file_size": view.file_size,
                "parsed_bytes": view.parsed_bytes,
                "summary": view.to_summary(),
                "groups": dict(mount.groups),
                "leader_epochs": [list(e) for e in mount.leader_epochs],
                "transactions": [t.to_dict()
                                 for t in view.transaction_list()],
                "committed": [_record_meta(r) for r in
                              committed[:SNAPSHOT_COMMITTED_LIMIT]],
                "committed_truncated": truncated,
                "batches": [_batch_meta(view, b) for b in batches],
                "batches_truncated": len(view.batches) > len(batches),
                "max_producer_epoch": {
                    str(k): v for k, v in view.max_epoch.items()},
            }
            snap = Snapshot(snap_id, mount_id, name or (snap_id + ".log"),
                            path, meta)
            self._snapshots[snap_id] = snap
            self._persist_locked()
            return snap

    def get_snapshot(self, snapshot_id):
        with self._lock:
            return self._snapshots.get(snapshot_id)

    def list_snapshots(self, mount_id=None):
        with self._lock:
            snaps = list(self._snapshots.values())
        if mount_id is not None:
            snaps = [s for s in snaps if s.mount_id == mount_id]
        return sorted(snaps, key=lambda s: s.created_at, reverse=True)

    def delete_snapshot(self, snapshot_id):
        with self._lock:
            snap = self._snapshots.pop(snapshot_id, None)
            if snap is None:
                return False
            self._persist_locked()
            # An in-flight download holds its own descriptor: unlink now and
            # let the transfer finish, then the old segment is cleaned up.
            try:
                os.remove(snap.path)
            except OSError:
                pass
            for stale in (snap.path + ".tmp",):
                try:
                    os.remove(stale)
                except OSError:
                    pass
            return True

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    def recover_mount(self, mount_id, leader_epochs=None,
                      catchup_bytes=None, persist_epochs=True):
        """Plan and apply replica recovery; source unchanged on refusal."""
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if leader_epochs is None:
                leader_epochs = mount.leader_epochs
            plan = plan_recovery(source_path=mount.source_path,
                                 epoch_table=leader_epochs,
                                 catchup_bytes=catchup_bytes)
            try:
                report = plan.report()
                if not plan.changed:
                    report["applied"] = False
                    report["reason"] = "nothing to recover"
                    report["groups"] = dict(mount.groups)
                    report["rolled_back_groups"] = {}
                    return report
                tmp = mount.source_path + ".tmp"
                # Build and fsync the whole replacement first; only then
                # swap it in.  Any failure leaves the old file in place.
                plan.write(tmp)
            finally:
                plan.close()
            os.replace(tmp, mount.source_path)

            new_view = SegmentView(path=mount.source_path).parse()
            old_view = mount.view
            mount.view = new_view
            try:
                old_view.close()
            except OSError:
                pass
            if persist_epochs:
                mount.leader_epochs = [tuple(e) for e in
                                       plan.epoch_table]
            # A truncated complete batch invalidates consumer positions
            # beyond the truncation base offset: rewind them to it.
            rolled_back = {}
            base = plan.truncation_base_offset
            if base is not None:
                for group, offset in list(mount.groups.items()):
                    if offset > base:
                        rolled_back[group] = {"from": offset, "to": base}
                        mount.groups[group] = base
            mount.default_group()
            self._persist_locked()
            report["applied"] = True
            report["reason"] = "recovered"
            report["groups"] = dict(mount.groups)
            report["rolled_back_groups"] = rolled_back
            report["summary"] = new_view.to_summary()
            report["transactions"] = [t.to_dict()
                                      for t in new_view.transaction_list()]
            report["max_producer_epoch"] = {
                str(k): v for k, v in new_view.max_epoch.items()}
            return report

    # ------------------------------------------------------------------
    def create_compaction_job(self, mount_id, group_id):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if mount.view.fatal is not None:
                raise ValueError(
                    "segment has a fatal parse error (%s); refusing to "
                    "compact" % mount.view.fatal["reason"])
            offset = self.get_group_offset(mount, group_id)
            job_id = "j-%s" % uuid.uuid4().hex[:12]
            job = Job(job_id, mount_id, group_id, offset)
            self._jobs[job_id] = job
            self._run_job(job, mount, offset)
            self._persist_locked()
            return job

    def _run_job(self, job, mount, earliest_unread):
        try:
            view = mount.view  # parsing is read-only; state stays unchanged
            plan = plan_compaction(view, earliest_unread)
            job.plan = plan.to_dict()
            out_path = os.path.join(self.job_dir, job.id + ".log")
            tmp = out_path + ".tmp"
            stats = plan.write_export(tmp)
            os.replace(tmp, out_path)
            job.path = out_path
            job.size = stats["output_bytes"]
            job.status = "DONE"
        except Exception as exc:  # keep process alive; record failure
            job.status = "FAILED"
            job.error = str(exc)

    def get_job(self, job_id):
        with self._lock:
            return self._jobs.get(job_id)

    def list_jobs(self):
        with self._lock:
            return sorted(self._jobs.values(),
                          key=lambda j: j.created_at, reverse=True)

    def shutdown(self):
        with self._lock:
            try:
                self._persist_locked()
            except OSError:
                pass
            for mount in self._mounts.values():
                try:
                    mount.view.close()
                except OSError:
                    pass
            self._mounts.clear()
