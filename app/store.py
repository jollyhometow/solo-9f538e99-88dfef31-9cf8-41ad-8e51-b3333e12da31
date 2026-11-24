"""Core state machine, merge reader and executor decommission/handoff logic.

Design summary
--------------
A single JSON *manifest* is the authoritative registry of where each shard's
word-count file currently lives. Every mutation rewrites it atomically
(tmp file + ``os.replace``), so any reader either sees the old or the new
generation, never a torn file.

Handoff (decommission) moves each shard of the leaving executor to its peer:

* the largest shard may be *recomputed* from the original text (at most one
  recompute, as required by the drill); its bytes never count against the
  copy budget;
* every other shard is copied byte-for-byte; its size counts against the
  copy budget;
* the manifest entry is switched to the new path only after the destination
  file is durably in place;
* the old file is deleted after the manifest switch has been persisted.

A merge that races a handoff reads a snapshot first. If its source file has
already been removed, the merge looks up that shard's *current* manifest
entry and reads it there instead. Each shard therefore contributes exactly
once: the snapshot fixes *which* shards are merged, the fallback only
changes *where* a given shard is read from.

Revision (replacing a mistyped shard's text)
--------------------------------------------
``revise_shard`` writes the new original text and word-count file, bumps the
shard's ``generation`` and only then switches the manifest.  The superseded
word-count file is *moved* to a retired area outside both tmpfs mounts, so
its tmpfs bytes are released before the response is sent while an already
accepted merge that snapshotted the old generation can still finish reading
it.  Revisions do not wait for in-flight merges and touch exactly one shard.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import Optional

from .config import Settings, settings as default_settings

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")

STATE_ACTIVE = "ACTIVE"
STATE_DECOMMISSIONING = "DECOMMISSIONING"
STATE_DECOMMISSIONED = "DECOMMISSIONED"


class StoreError(Exception):
    """Base error carrying an HTTP status code."""

    status_code = 400


class NotFoundError(StoreError):
    status_code = 404


class ConflictError(StoreError):
    status_code = 409


class HandoffError(StoreError):
    status_code = 500


class RevisionError(StoreError):
    status_code = 500


@dataclass
class Shard:
    job_id: str
    shard_id: int
    executor_id: str
    path: str
    original_path: str
    size_bytes: int
    # Bumped on every successful text revision. A merge records the
    # generation it was accepted against and always reads that one.
    generation: int = 0

    def to_info(self) -> dict:
        return asdict(self)


@dataclass
class Executor:
    executor_id: str
    dir: str
    state: str = STATE_ACTIVE


@dataclass
class Manifest:
    shards: dict[str, dict[int, Shard]] = field(default_factory=dict)
    executors: dict[str, Executor] = field(default_factory=dict)
    next_shard: dict[str, int] = field(default_factory=dict)


def tokenize(text: str) -> list[str]:
    """Whitespace tokenizer, matching the drill's '按空白分词' rule."""
    return text.split()


def count_words(text: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for token in tokenize(text):
        counts[token] = counts.get(token, 0) + 1
    return counts


def _validate_id(kind: str, value: str) -> None:
    if not _ID_RE.match(value):
        raise StoreError(f"invalid {kind}: {value!r} (allowed: letters, digits, _ . -)")


def _atomic_write_text(path: str, data: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def _atomic_write_json(path: str, payload: dict) -> None:
    _atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


def _copy_bytes(src: str, dst: str) -> int:
    """Copy a file across potentially different file systems, return size."""
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = f"{dst}.tmp.{os.getpid()}.{threading.get_ident()}"
    total = 0
    try:
        with open(src, "rb") as inp, open(tmp, "wb") as out:
            while True:
                chunk = inp.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                total += len(chunk)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, dst)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    return total


def _read_word_count(path: str) -> dict[str, int]:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise HandoffError(f"corrupt word-count file: {path}")
    return {str(k): int(v) for k, v in data.items()}


def _fs_info(path: str) -> dict:
    st = os.stat(path)
    return {"path": path, "device": st.st_dev, "inode": st.st_ino}


def _rename_or_copy(src: str, dst: str) -> None:
    """Move ``src`` to ``dst`` across file systems, replacing ``dst``.

    tmpfs-to-tmpfs rename is never possible, and the retired area is
    deliberately on a third file system, so this is the same copy semantics
    as a handoff.  ``os.replace`` is still attempted first for the case where
    both paths do share a file system.
    """
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    try:
        os.replace(src, dst)
        return
    except OSError:
        pass
    tmp = f"{dst}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with open(src, "rb") as inp, open(tmp, "wb") as out:
            shutil.copyfileobj(inp, out, 1024 * 1024)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, dst)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    os.unlink(src)


class Store:
    def __init__(self, config: Optional[Settings] = None):
        self.cfg = config or default_settings
        self._lock = threading.RLock()
        # (job_id, shard_id) of revisions currently doing file IO. Used to
        # reject a handoff that arrives while that shard is being revised.
        self._revisions: set[tuple[str, int]] = set()
        # In-flight merges and the (job, shard) generations they pinned.
        # A retired word-count file is only deleted once nothing pins it.
        self._merge_pins: dict[int, set[tuple[str, int, int]]] = {}
        self._merge_seq = 0
        self.manifest = Manifest()
        for exec_id, directory in self.cfg.executor_dirs.items():
            self.manifest.executors[exec_id] = Executor(exec_id, directory)
        self._ensure_dirs()
        self._load_manifest()

    # ------------------------------------------------------------------ setup
    def _ensure_dirs(self) -> None:
        for directory in [*self.cfg.executor_dirs.values(), self.cfg.originals_dir]:
            os.makedirs(directory, exist_ok=True)
        os.makedirs(os.path.dirname(self.cfg.manifest_path), exist_ok=True)
        os.makedirs(self._retired_dir(), exist_ok=True)

    def _retired_dir(self) -> str:
        """Root of the superseded word-count files (never on a tmpfs)."""
        if self.cfg.retired_dir:
            return self.cfg.retired_dir
        return os.path.join(os.path.dirname(self.cfg.manifest_path), "retired")

    def _load_manifest(self) -> None:
        if not os.path.exists(self.cfg.manifest_path):
            self._persist_locked()
            return
        with open(self.cfg.manifest_path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        for exec_id, ex in raw.get("executors", {}).items():
            if exec_id in self.manifest.executors:
                self.manifest.executors[exec_id].state = ex.get(
                    "state", STATE_ACTIVE
                )
        for job_id, shards in raw.get("shards", {}).items():
            bucket: dict[int, Shard] = {}
            for key, val in shards.items():
                bucket[int(key)] = Shard(**val)
            self.manifest.shards[job_id] = bucket
        self.manifest.next_shard = {
            k: int(v) for k, v in raw.get("next_shard", {}).items()
        }
        # Crash recovery: a half-finished handoff leaves the source intact,
        # so every executor is usable again after a process restart.
        for executor in self.manifest.executors.values():
            if executor.state == STATE_DECOMMISSIONING:
                executor.state = STATE_ACTIVE
        # No merge can be in flight right after a restart. Reconcile the
        # retired area against the manifest: an equal-generation retired file
        # whose live path is missing means we crashed between "park old file"
        # and "switch manifest"; move it back instead of deleting data.
        self._recover_retired_locked()

    def _persist_locked(self) -> None:
        payload = {
            "executors": {
                eid: {"executor_id": e.executor_id, "dir": e.dir, "state": e.state}
                for eid, e in self.manifest.executors.items()
            },
            "shards": {
                job: {str(sid): asdict(sh) for sid, sh in bucket.items()}
                for job, bucket in self.manifest.shards.items()
            },
            "next_shard": dict(self.manifest.next_shard),
        }
        _atomic_write_json(self.cfg.manifest_path, payload)

    # ---------------------------------------------------------------- helpers
    def _executor(self, exec_id: str) -> Executor:
        executor = self.manifest.executors.get(exec_id)
        if executor is None:
            raise NotFoundError(
                f"unknown executor {exec_id!r}; known: {sorted(self.manifest.executors)}"
            )
        return executor

    def _shard_paths(self, job_id: str, shard_id: int, executor: Executor) -> tuple[str, str]:
        job_dir = os.path.join(executor.dir, job_id)
        wc_path = os.path.join(job_dir, f"shard-{shard_id}.wc.json")
        original_path = os.path.join(
            self.cfg.originals_dir, job_id, f"shard-{shard_id}.txt"
        )
        return wc_path, original_path

    def _snapshot_job_locked(self, job_id: str) -> list[Shard]:
        bucket = self.manifest.shards.get(job_id)
        if not bucket:
            raise NotFoundError(f"job {job_id!r} has no shards")
        # Copies, not live references: a concurrent handoff or revision
        # mutates the manifest's Shard in place, and the snapshot must pin
        # the version this merge was accepted against.
        return [Shard(**asdict(bucket[sid])) for sid in sorted(bucket)]

    # ---------------------------------------------------------------- submit
    def submit_shard(
        self,
        job_id: str,
        shard_id: Optional[int],
        executor_id: str,
        text: str,
    ) -> Shard:
        _validate_id("job_id", job_id)
        _validate_id("executor_id", executor_id)
        with self._lock:
            executor = self._executor(executor_id)
            if executor.state != STATE_ACTIVE:
                raise ConflictError(
                    f"executor {executor_id!r} is {executor.state}; "
                    "submissions are only accepted by ACTIVE executors"
                )
            bucket = self.manifest.shards.setdefault(job_id, {})
            if shard_id is None:
                shard_id = self.manifest.next_shard.get(job_id, 0)
                self.manifest.next_shard[job_id] = shard_id + 1
            else:
                if shard_id in bucket:
                    raise ConflictError(
                        f"shard {shard_id} of job {job_id!r} already exists"
                    )
                self.manifest.next_shard[job_id] = max(
                    self.manifest.next_shard.get(job_id, 0), shard_id + 1
                )
            wc_path, original_path = self._shard_paths(job_id, shard_id, executor)
            counts = count_words(text)
            # Original text first, outside any executor directory.
            _atomic_write_text(original_path, text)
            # Then the per-shard word-count (shuffle) file in the executor dir.
            _atomic_write_json(wc_path, counts)
            size = os.path.getsize(wc_path)
            shard = Shard(
                job_id=job_id,
                shard_id=shard_id,
                executor_id=executor_id,
                path=wc_path,
                original_path=original_path,
                size_bytes=size,
            )
            bucket[shard_id] = shard
            self._persist_locked()
            return shard

    # --------------------------------------------------------------- revise
    def revise_shard(self, job_id: str, shard_id: int, text: str) -> Shard:
        """Replace a shard's original text and recompute only its word count.

        Ordering guarantees:

        * Revisions and handoffs are mutually exclusive per shard.  Both
          register under the manifest lock before doing any IO; whichever
          arrives second is rejected with 409 instead of blocking.
        * The new original text and a *new generation* word-count file are
          written before the manifest switch.  A write or registration
          failure rolls back to the old text, old counts and old ownership.
        * The superseded word-count file is moved to the retired area (on a
          third file system, never a tmpfs) before returning.  That releases
          its tmpfs bytes immediately, while a merge that already snapshotted
          the old generation can still finish by following it there.
        * Only the revised shard is recomputed; no other shard's file or
          manifest entry is touched.
        """
        _validate_id("job_id", job_id)
        key = (job_id, shard_id)
        with self._lock:
            bucket = self.manifest.shards.get(job_id)
            shard = bucket.get(shard_id) if bucket else None
            if shard is None:
                raise NotFoundError(
                    f"shard {shard_id} of job {job_id!r} does not exist"
                )
            executor = self._executor(shard.executor_id)
            self._ensure_revisable(shard, executor)
            if key in self._revisions:
                raise ConflictError(
                    f"shard {shard_id} of job {job_id!r} is already being revised"
                )
            self._revisions.add(key)

        old_state = asdict(shard)
        old_wc_path = shard.path
        original_path = shard.original_path
        old_generation = shard.generation
        new_generation = old_generation + 1
        new_wc_path = self._generation_path(
            job_id, shard_id, executor, new_generation
        )
        retired_path = self._retired_path(job_id, shard_id, old_generation)
        try:
            try:
                with open(original_path, "r", encoding="utf-8") as fh:
                    old_text = fh.read()
            except OSError as exc:
                raise RevisionError(
                    f"cannot read original text for shard {shard_id} of job "
                    f"{job_id!r}: {exc}"
                ) from exc
            counts = count_words(text)

            # Phase 1 - write the new generation word-count file at a fresh
            # path; nothing references it yet, so a failure just unlinks it.
            try:
                _atomic_write_json(new_wc_path, counts)
            except OSError as exc:
                self._safe_unlink(new_wc_path)
                raise RevisionError(
                    f"failed writing revised shard {shard_id} of job "
                    f"{job_id!r}: {exc}"
                ) from exc

            # Phase 2 - replace the original text. ``_atomic_write_text``
            # swaps via os.replace, so a failure leaves the old file intact.
            try:
                _atomic_write_text(original_path, text)
            except OSError as exc:
                self._safe_unlink(new_wc_path)
                raise RevisionError(
                    f"failed writing revised original text for shard "
                    f"{shard_id} of job {job_id!r}: {exc}"
                ) from exc

            # Phase 3 - park the superseded word-count file outside tmpfs.
            # On success this releases its tmpfs bytes before we return.
            try:
                _rename_or_copy(old_wc_path, retired_path)
            except OSError as exc:
                self._safe_unlink(retired_path)
                self._safe_unlink(new_wc_path)
                self._restore_original(original_path, old_text)
                raise RevisionError(
                    f"failed retiring old word-count file for shard {shard_id} "
                    f"of job {job_id!r}: {exc}"
                ) from exc

            # Phase 4 - atomic manifest switch with the generation bump.
            with self._lock:
                current = self.manifest.shards.get(job_id, {}).get(shard_id)
                live_executor = self._executor(shard.executor_id)
                if current is None or current.generation != old_generation:
                    # Defensive: the revision marker makes this unreachable
                    # through the API, but never switch on a changed entry.
                    self._rollback_revision(
                        old_state, original_path, old_text,
                        old_wc_path, new_wc_path, retired_path, persist=False,
                    )
                    raise ConflictError(
                        f"shard {shard_id} of job {job_id!r} changed during revision"
                    )
                try:
                    self._ensure_revisable(current, live_executor)
                except StoreError:
                    self._rollback_revision(
                        old_state, original_path, old_text,
                        old_wc_path, new_wc_path, retired_path, persist=False,
                    )
                    raise
                current.path = new_wc_path
                current.generation = new_generation
                current.size_bytes = os.path.getsize(new_wc_path)
                try:
                    self._persist_locked()
                except Exception as exc:
                    self._rollback_revision(
                        old_state, original_path, old_text,
                        old_wc_path, new_wc_path, retired_path,
                        persist=True,
                    )
                    raise RevisionError(
                        f"failed registering revision for shard {shard_id} of "
                        f"job {job_id!r}: {exc}"
                    ) from exc
                # The old generation is no longer live. If no accepted merge
                # pinned it, drop the parked copy right away rather than
                # accumulate it; otherwise the last merge releases it.
                self._maybe_delete_retired_locked(
                    job_id, shard_id, old_generation
                )
                return current
        finally:
            with self._lock:
                self._revisions.discard(key)

    def _rollback_revision(
        self,
        old_state: dict,
        original_path: str,
        old_text: str,
        old_wc_path: str,
        new_wc_path: str,
        retired_path: str,
        persist: bool,
    ) -> None:
        """Return a failed revision to old text, old counts and old ownership."""
        bucket = self.manifest.shards.get(old_state["job_id"], {})
        current = bucket.get(old_state["shard_id"])
        if current is not None:
            for name, value in old_state.items():
                setattr(current, name, value)
        self._safe_unlink(new_wc_path)
        try:
            _rename_or_copy(retired_path, old_wc_path)
        except OSError:
            pass
        self._restore_original(original_path, old_text)
        if persist:
            try:
                self._persist_locked()
            except Exception:
                pass

    def _ensure_revisable(self, shard: Shard, executor: Executor) -> None:
        if executor.state == STATE_DECOMMISSIONING:
            raise ConflictError(
                f"executor {executor.executor_id!r} is already handing off; "
                f"shard {shard.shard_id} of job {shard.job_id!r} cannot be revised"
            )
        if executor.state != STATE_ACTIVE:
            raise ConflictError(
                f"executor {executor.executor_id!r} is {executor.state}; "
                "shards on it can no longer be revised"
            )

    @staticmethod
    def _restore_original(original_path: str, old_text: str) -> None:
        try:
            _atomic_write_text(original_path, old_text)
        except OSError:
            pass

    def _generation_path(
        self, job_id: str, shard_id: int, executor: Executor, generation: int
    ) -> str:
        """Word-count path for one generation.

        Generation 0 keeps the plain ``shard-<n>.wc.json`` name so the
        initial layout is unchanged; later generations get a distinct name
        so the superseded file can be moved away without a reader that has
        not opened it yet seeing the new content at the old path.
        """
        job_dir = os.path.join(executor.dir, job_id)
        if generation == 0:
            return os.path.join(job_dir, f"shard-{shard_id}.wc.json")
        return os.path.join(job_dir, f"shard-{shard_id}.gen-{generation}.wc.json")

    def _retired_path(self, job_id: str, shard_id: int, generation: int) -> str:
        return os.path.join(
            self._retired_dir(),
            job_id,
            f"shard-{shard_id}.gen-{generation}.wc.json",
        )

    # ------------------------------------------------------- retired-GC
    #
    # A superseded word-count file is parked in ``retired_dir`` so merges
    # accepted against its generation can still read it.  It may be deleted
    # as soon as (a) the manifest no longer names that generation and (b) no
    # in-flight merge pins it.  Pins are registered in the same lock
    # acquisition that takes the merge snapshot, so the two conditions are
    # always evaluated against a consistent view.

    def _maybe_delete_retired_locked(
        self, job_id: str, shard_id: int, generation: int
    ) -> None:
        current = self.manifest.shards.get(job_id, {}).get(shard_id)
        if current is not None and current.generation == generation:
            return  # still the live generation: nothing retired to delete
        key = (job_id, shard_id, generation)
        if any(key in pinned for pinned in self._merge_pins.values()):
            return  # an accepted merge may still open it
        self._safe_unlink(self._retired_path(job_id, shard_id, generation))

    def _recover_retired_locked(self) -> None:
        """Roll back a revision that crashed after parking, before switching.

        For every parked generation equal to a shard's current generation,
        the manifest still names that shard but the live word-count path was
        moved away. That can only be an interrupted revision whose manifest
        write never landed: put the file back so the old version stays live.
        Parked files for older generations are unreachable and are dropped.
        """
        root = self._retired_dir()
        if not os.path.isdir(root):
            return
        for job_id in os.listdir(root):
            job_dir = os.path.join(root, job_id)
            if not os.path.isdir(job_dir):
                continue
            for name in os.listdir(job_dir):
                match = re.match(
                    r"^shard-(?P<sid>\d+)\.gen-(?P<gen>\d+)\.wc\.json$", name
                )
                if not match:
                    continue
                sid, gen = int(match["sid"]), int(match["gen"])
                parked = os.path.join(job_dir, name)
                current = self.manifest.shards.get(job_id, {}).get(sid)
                if current is not None and current.generation == gen:
                    if not os.path.exists(current.path):
                        try:
                            _rename_or_copy(parked, current.path)
                        except OSError:
                            pass
                    else:
                        self._safe_unlink(parked)
                else:
                    self._safe_unlink(parked)
            try:
                os.rmdir(job_dir)
            except OSError:
                pass

    # ----------------------------------------------------------------- merge
    def merge_word_counts(self, job_id: str) -> tuple[dict[str, int], list[Shard]]:
        """Read and merge every shard's word-count file, exactly once each.

        Snapshots the shard list under the lock and pins each shard's
        generation while doing so; the IO then runs without the lock so a
        concurrent handoff or revision is not blocked. A shard whose file
        moved or was superseded between snapshot and open is re-located at
        the *same generation*.
        """
        with self._lock:
            snapshot = self._snapshot_job_locked(job_id)
            self._merge_seq += 1
            merge_id = self._merge_seq
            self._merge_pins[merge_id] = {
                (s.job_id, s.shard_id, s.generation) for s in snapshot
            }
        try:
            merged: dict[str, int] = {}
            detail: list[Shard] = []
            for shard in snapshot:
                counts, located = self._read_one_with_fallback(shard)
                for word, n in counts.items():
                    merged[word] = merged.get(word, 0) + n
                detail.append(located)
            return merged, detail
        finally:
            with self._lock:
                pinned = self._merge_pins.pop(merge_id, set())
                for job, sid, gen in pinned:
                    self._maybe_delete_retired_locked(job, sid, gen)

    def _read_one_with_fallback(self, shard: Shard) -> tuple[dict[str, int], Shard]:
        """Read one shard's snapshot generation, exactly once.

        The snapshot pins both the path and the generation. A path may move
        (handoff) and the file at that path may be superseded (revision);
        in both cases the *same generation* is retried at its new path. A
        later generation is never substituted, because that would change
        the counts this merge was accepted against.
        """
        pinned = shard
        last_error: Optional[Exception] = None
        for _ in range(3):
            path = pinned.path
            if self.cfg.merge_read_delay:
                time.sleep(self.cfg.merge_read_delay)
            try:
                return _read_word_count(path), pinned
            except FileNotFoundError as exc:
                last_error = exc
                with self._lock:
                    pinned = self._relocate_locked(pinned)
                if pinned is None:
                    break
            except json.JSONDecodeError as exc:
                raise HandoffError(f"unreadable word-count file {path}: {exc}") from exc
        raise HandoffError(
            f"word-count file for shard {shard.shard_id} of job "
            f"{shard.job_id!r} disappeared: {last_error}"
        )

    def _relocate_locked(self, shard: Shard) -> Optional[Shard]:
        """Find where the snapshot generation of ``shard`` lives now.

        Returns a copy pointing at an existing file, or None when the
        generation is gone.  The manifest entry's current path may already
        hold a *newer* generation (revision), in which case this generation
        is only reachable through its retired path; it must never be
        substituted with the newer one, since the merge was accepted against
        the older counts.
        """
        bucket = self.manifest.shards.get(shard.job_id, {})
        current = bucket.get(shard.shard_id)
        if (
            current is not None
            and current.generation == shard.generation
            and os.path.exists(current.path)
        ):
            return Shard(**asdict(current))
        retired = self._retired_path(
            shard.job_id, shard.shard_id, shard.generation
        )
        if os.path.exists(retired):
            relocated = Shard(**asdict(shard))
            relocated.path = retired
            return relocated
        return None

    # ---------------------------------------------------------- decommission
    def _plan_handoff_locked(
        self, source: Executor
    ) -> tuple[list[Shard], Optional[Shard], int, int]:
        """Return (to_copy, recompute_target, copy_cost, total_intermediate_bytes)."""
        owned: list[Shard] = []
        for bucket in self.manifest.shards.values():
            owned.extend(s for s in bucket.values() if s.executor_id == source.executor_id)
        owned.sort(key=lambda s: s.shard_id)
        total = sum(s.size_bytes for s in owned)
        # Recompute at most one shard: pick the largest so the copy cost is
        # minimized, giving the handoff the best chance to fit the budget.
        recompute = max(owned, key=lambda s: s.size_bytes) if owned else None
        to_copy = [s for s in owned if s is not recompute]
        copy_cost = sum(s.size_bytes for s in to_copy)
        return to_copy, recompute, copy_cost, total

    def decommission(
        self, executor_id: str, budget: int
    ) -> dict:
        _validate_id("executor_id", executor_id)
        with self._lock:
            source = self._executor(executor_id)
            if source.state == STATE_DECOMMISSIONED:
                raise ConflictError(f"executor {executor_id!r} is already decommissioned")
            if source.state == STATE_DECOMMISSIONING:
                raise ConflictError(f"executor {executor_id!r} is already being decommissioned")
            peer_ids = [eid for eid in self.manifest.executors if eid != executor_id]
            if not peer_ids:
                raise ConflictError("no peer executor available for handoff")
            peer = self.manifest.executors[peer_ids[0]]
            if peer.state != STATE_ACTIVE:
                raise ConflictError(
                    f"peer executor {peer.executor_id!r} is {peer.state}; cannot receive shards"
                )
            # A revision in progress on any of the source's shards owns that
            # shard's files; a handoff arriving now must lose with 409.
            owned_keys = {
                (s.job_id, s.shard_id)
                for bucket in self.manifest.shards.values()
                for s in bucket.values()
                if s.executor_id == executor_id
            }
            busy = sorted(self._revisions & owned_keys)
            if busy:
                raise ConflictError(
                    f"executor {executor_id!r} has shards being revised "
                    f"({', '.join(f'{job}:{sid}' for job, sid in busy)}); "
                    "retry the handoff afterwards"
                )
            to_copy, recompute, copy_cost, total = self._plan_handoff_locked(source)
            # Budget is a hard ceiling: over-budget requests fail before any
            # byte is copied, leaving every shard at its original location.
            if copy_cost > budget:
                return {
                    "success": False,
                    "reason": (
                        f"copy need {copy_cost}B exceeds budget {budget}B "
                        f"(recomputing shard {recompute.shard_id if recompute else '-'} "
                        "from original text is already factored in)"
                    ),
                    "copied_bytes": 0,
                    "copied_shard_ids": [],
                    "recomputed_shard_id": None,
                    "planned_total_bytes": total,
                    "moved": [],
                    "peer_executor_id": peer.executor_id,
                }
            source.state = STATE_DECOMMISSIONING
            self._persist_locked()

        staged: list[tuple[Shard, str, str]] = []  # (shard, old_path, new_path)
        moved: list[Shard] = []
        copied_bytes = 0
        copied_ids: list[int] = []
        recomputed_id: Optional[int] = None
        try:
            # Phase 1 - stage ALL destination files while the manifest still
            # points at the originals. No source file is touched here, so a
            # failure at any point leaves the live configuration unchanged.
            for shard in to_copy:
                dst = self._generation_path(
                    shard.job_id, shard.shard_id, peer, shard.generation
                )
                if os.path.abspath(dst) == os.path.abspath(shard.path):
                    raise HandoffError("source and destination path collide")
                try:
                    n = _copy_bytes(shard.path, dst)
                except OSError as exc:
                    raise HandoffError(
                        f"failed copying shard {shard.shard_id} of job "
                        f"{shard.job_id!r}: {exc}"
                    ) from exc
                if self.cfg.handoff_step_delay:
                    time.sleep(self.cfg.handoff_step_delay)
                staged.append((shard, shard.path, dst))
                copied_bytes += n
                copied_ids.append(shard.shard_id)

            # At most one shard is recomputed from the original text.
            if recompute is not None:
                if not os.path.exists(recompute.original_path):
                    raise HandoffError(
                        f"original text missing for recompute: {recompute.original_path}"
                    )
                try:
                    with open(recompute.original_path, "r", encoding="utf-8") as fh:
                        text = fh.read()
                    dst = self._generation_path(
                        recompute.job_id, recompute.shard_id, peer,
                        recompute.generation,
                    )
                    _atomic_write_json(dst, count_words(text))
                except OSError as exc:
                    raise HandoffError(
                        f"failed recomputing shard {recompute.shard_id} of job "
                        f"{recompute.job_id!r}: {exc}"
                    ) from exc
                if self.cfg.handoff_step_delay:
                    time.sleep(self.cfg.handoff_step_delay)
                staged.append((recompute, recompute.path, dst))
                recomputed_id = recompute.shard_id

            # Phase 2 - every destination file is in place; switch all
            # manifest entries atomically (one persisted manifest revision).
            with self._lock:
                for shard, old_path, dst in staged:
                    shard.executor_id = peer.executor_id
                    shard.path = dst
                    shard.size_bytes = os.path.getsize(dst)
                    self.manifest.shards[shard.job_id][shard.shard_id] = shard
                    moved.append(shard)
                source.state = STATE_DECOMMISSIONED
                self._persist_locked()

            # Phase 3 - only now are the old files removed. A racing merge
            # that snapshotted earlier either still finds the old file (it
            # cannot be deleted before phase 2) or follows the new manifest
            # entry to the staged destination; both contain identical counts.
            for _, old_path, _ in staged:
                self._safe_unlink(old_path)
            self._clear_source_dir(source.dir)
        except HandoffError:
            self._rollback(source, [dst for _, _, dst in staged])
            raise
        except Exception as exc:
            self._rollback(source, [dst for _, _, dst in staged])
            raise HandoffError(f"handoff failed: {exc}") from exc

        return {
            "success": True,
            "reason": None,
            "copied_bytes": copied_bytes,
            "copied_shard_ids": sorted(copied_ids),
            "recomputed_shard_id": recomputed_id,
            "planned_total_bytes": total,
            "moved": moved,
            "peer_executor_id": peer.executor_id,
        }

    @staticmethod
    def _safe_unlink(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def _clear_source_dir(self, directory: str) -> None:
        """Remove leftover files/job sub-directories of a decommissioned executor."""
        for root, dirs, files in os.walk(directory, topdown=False):
            for name in files:
                self._safe_unlink(os.path.join(root, name))
            for name in dirs:
                full = os.path.join(root, name)
                try:
                    os.rmdir(full)
                except OSError:
                    pass

    def _rollback(self, source: Executor, staged_dsts: list[str]) -> None:
        """Remove staged destination files; manifest entries were never changed."""
        for dst in staged_dsts:
            self._safe_unlink(dst)
        with self._lock:
            source.state = STATE_ACTIVE
            self._persist_locked()

    # ------------------------------------------------------------------ views
    def executor_status(self) -> list[Executor]:
        return list(self.manifest.executors.values())

    def shards_of(self, executor_id: str) -> list[Shard]:
        executor = self._executor(executor_id)
        out: list[Shard] = []
        for bucket in self.manifest.shards.values():
            out.extend(s for s in bucket.values() if s.executor_id == executor.executor_id)
        return sorted(out, key=lambda s: (s.job_id, s.shard_id))

    def filesystem_info(self) -> dict:
        return {
            "originals_dir": _fs_info(self.cfg.originals_dir),
            "retired_dir": _fs_info(self._retired_dir()),
            "executors": {
                eid: _fs_info(ex.dir) for eid, ex in self.manifest.executors.items()
            },
            "note": "different 'device' values mean different mounted file systems",
        }

    def reset(self) -> None:
        """Test-only: wipe data and return to the empty initial state."""
        with self._lock:
            for directory in list(self.cfg.executor_dirs.values()) + [
                self.cfg.originals_dir,
                self._retired_dir(),
            ]:
                self._clear_source_dir(directory)
            self._revisions.clear()
            self.manifest.shards.clear()
            self.manifest.next_shard.clear()
            for executor in self.manifest.executors.values():
                executor.state = STATE_ACTIVE
            self._persist_locked()
