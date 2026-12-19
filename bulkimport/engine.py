"""The import engine: tracking, idempotency, retry, resume, rollback.

Design (see the requirements spec):
* Every item has a persisted state; every transition is committed at once.
* Re-running never duplicates: before writing, the engine checks the target
  (FR-2.2), and adopts a node left behind by an interrupted attempt.
* Transient errors retry with backoff; data/security/policy errors fail only
  that item; resource exhaustion and a high transient failure rate pause the job.
"""

import csv
import os
import random
import time
from collections import deque
from dataclasses import asdict, dataclass, fields
from pathlib import Path, PurePosixPath

from . import store as S
from .errors import (
    SUGGESTED_FIX,
    DataError,
    InvalidState,
    ItemError,
    JobConflict,
    PauseJob,
    PolicyError,
    ResourceExhausted,
    TransientError,
)
from .targets import sha256_file, target_from_spec

INVALID_CHARS = set('"*\\<>?:|')


@dataclass
class Options:
    batch_size: int = 100
    max_attempts: int = 5
    backoff_base: float = 0.5
    backoff_max: float = 30.0
    duplicates: str = "skip"  # skip | fail
    fail_fast: bool = False
    breaker_threshold: float = 0.2
    breaker_window: int = 100
    breaker_min_samples: int = 20
    stale_after: float = 60.0  # seconds without a heartbeat = job was interrupted

    @classmethod
    def from_dict(cls, d):
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in (d or {}).items() if k in known})

    def to_dict(self):
        return asdict(self)


def validate_name(rel_path):
    """Return a problem description, or None. Mirrors Alfresco's name rules."""
    for part in PurePosixPath(rel_path).parts:
        if len(part) > 255:
            return f"name longer than 255 characters: {part[:40]}..."
        if any(c in INVALID_CHARS or ord(c) < 32 for c in part):
            return f'name contains a character not allowed in Alfresco (" * \\ < > ? : |): {part}'
        if part.endswith((".", " ")):
            return f"name ends with a dot or space: {part!r}"
    return None


def scan(source):
    """Yield (relative posix path, size) for every regular file under source."""
    root = Path(source)
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        for name in sorted(filenames):
            p = Path(dirpath) / name
            if p.is_symlink() or not p.is_file():
                continue
            yield p.relative_to(root).as_posix(), p.stat().st_size


class Engine:
    def __init__(self, store, target_factory=target_from_spec, sleep=time.sleep, now=time.time):
        self.store = store
        self.target_factory = target_factory
        self.sleep = sleep
        self.now = now

    # ------------------------------------------------------------------ jobs
    def create_job(self, source, target_spec, options=None):
        src = Path(source).resolve()
        if not src.is_dir():
            raise ValueError(f"source is not a directory: {source}")
        options = options or Options()
        for other in self.store.active_jobs(str(src), target_spec):
            if not self._is_stale(other):
                raise JobConflict(
                    f"job {other['id']} is already importing {src} into this target"
                )
        return self.store.create_job(str(src), target_spec, options.to_dict())

    def _is_stale(self, job):
        stale_after = Options.from_dict(job["options"]).stale_after
        return job["state"] == S.RUNNING and self.now() - (job["heartbeat"] or 0) >= stale_after

    def _job(self, job_id):
        job = self.store.get_job(job_id)
        if job is None:
            raise KeyError(f"no such job: {job_id}")
        return job

    def run(self, job_id):
        """Run (or continue) a job until it finishes, pauses, is cancelled, or fails."""
        job = self._job(job_id)
        opts = Options.from_dict(job["options"])
        target = self.target_factory(job["target"])
        self.store.set_job(
            job_id, state=S.RUNNING, control="run", message=None,
            started_at=job["started_at"] or self.now(), ended_at=None,
        )
        if not job["scanned"]:
            self.store.add_items(job_id, scan(job["source"]))
            self.store.set_job(job_id, scanned=1)
        # Items left IN_PROGRESS by a crash are re-evaluated, not trusted (FR-3.3).
        self.store.reset_items(job_id, S.IN_PROGRESS, S.PENDING)

        window = deque(maxlen=opts.breaker_window)
        while True:
            control = self._job(job_id)["control"]
            if control == "pause":
                self.store.set_job(job_id, state=S.PAUSED, message="Paused by operator")
                return
            if control == "cancel":
                self.store.set_job(
                    job_id, state=S.CANCELLED, ended_at=self.now(), message="Cancelled by operator"
                )
                return
            batch = self.store.next_batch(job_id, opts.batch_size)
            if not batch:
                break
            for item in batch:
                try:
                    state, transient = self._process_item(job, opts, target, item)
                except PauseJob as p:
                    self.store.set_job(job_id, state=S.PAUSED, message=str(p))
                    return
                window.append(transient)
                if state == S.FAILED and opts.fail_fast:
                    self.store.set_job(
                        job_id, state=S.FAILED_JOB, ended_at=self.now(),
                        message=f"Stopped on first failure ({item['rel_path']})",
                    )
                    return
                if len(window) >= opts.breaker_min_samples:
                    rate = sum(window) / len(window)
                    if rate > opts.breaker_threshold:
                        self.store.set_job(
                            job_id, state=S.PAUSED,
                            message=(
                                f"Circuit breaker: {sum(window)} of the last {len(window)} items "
                                "failed with transient errors. Fix the cause, then Resume."
                            ),
                        )
                        return
            self.store.heartbeat(job_id)  # checkpoint after every batch (FR-3.1)

        counts = self.store.counts(job_id)
        final = S.COMPLETED_WITH_ERRORS if counts.get(S.FAILED) else S.COMPLETED
        self.store.set_job(job_id, state=final, ended_at=self.now(), message=self.summary(job_id))

    def resume(self, job_id):
        job = self._job(job_id)
        if not (job["state"] in (S.PAUSED, S.FAILED_JOB) or self._is_stale(job)):
            raise InvalidState(f"cannot resume a job in state {job['state']}")
        self.run(job_id)

    def retry_failed(self, job_id):
        job = self._job(job_id)
        allowed = (S.COMPLETED_WITH_ERRORS, S.PAUSED, S.FAILED_JOB)
        if not (job["state"] in allowed or self._is_stale(job)):
            raise InvalidState(f"cannot retry failed items of a job in state {job['state']}")
        if not self.store.counts(job_id).get(S.FAILED):
            raise InvalidState("the job has no failed items")
        self.store.reset_items(job_id, S.FAILED, S.PENDING, clear_errors=True)
        self.run(job_id)

    def request_control(self, job_id, action):
        """pause / cancel. A running job honours it at the next batch boundary."""
        job = self._job(job_id)
        running = job["state"] == S.RUNNING and not self._is_stale(job)
        if action not in ("pause", "cancel"):
            raise ValueError(action)
        if running:
            self.store.set_job(job_id, control=action)
        elif action == "cancel" and job["state"] in (
            S.QUEUED, S.PAUSED, S.FAILED_JOB, S.COMPLETED_WITH_ERRORS, S.RUNNING,
        ):
            self.store.set_job(job_id, state=S.CANCELLED, ended_at=self.now(), message="Cancelled")
        else:
            raise InvalidState(f"cannot {action} a job in state {job['state']}")

    # --------------------------------------------------------------- items
    def _process_item(self, job, opts, target, item):
        """Returns (final item state, whether it failed transiently)."""
        st = self.store
        rel = item["rel_path"]
        before = item["attempts"]
        tries = 1
        st.update_item(item["id"], state=S.IN_PROGRESS, attempts=before + 1)
        try:
            problem = validate_name(rel)
            if problem:
                raise DataError(problem)
            path = Path(job["source"]) / rel
            try:
                size = path.stat().st_size
                checksum = sha256_file(path)
            except FileNotFoundError:
                st.update_item(item["id"], state=S.SKIPPED, error_category="data",
                               error_message="source file missing")
                return S.SKIPPED, False
            except PermissionError as e:
                raise DataError(f"source file unreadable: {e}") from e

            existing = target.find(rel)
            node_id = None
            if existing is not None:
                same = existing.size == size and existing.checksum in (None, checksum)
                if same and before > 0:
                    node_id = existing.node_id  # our own node from an interrupted attempt
                elif same:
                    st.update_item(item["id"], state=S.SKIPPED, size=size, checksum=checksum,
                                   node_id=existing.node_id, error_category="policy",
                                   error_message="duplicate: identical content already in target")
                    return S.SKIPPED, False
                elif opts.duplicates == "fail":
                    raise PolicyError("a different file already exists at this path")
                else:
                    st.update_item(item["id"], state=S.SKIPPED, size=size, checksum=checksum,
                                   error_category="policy",
                                   error_message="different file already exists; skipped by policy")
                    return S.SKIPPED, False

            while node_id is None:
                try:
                    node_id = target.upload(rel, path, checksum)
                except TransientError:
                    if tries >= opts.max_attempts:
                        raise
                    st.update_item(item["id"], attempts=before + tries + 1)
                    delay = min(opts.backoff_max, opts.backoff_base * 2 ** (tries - 1))
                    self.sleep(delay * random.uniform(0.5, 1.0))
                    tries += 1
                    # The failed call may have written the node before erroring.
                    again = target.find(rel)
                    if again is not None and again.size == size and again.checksum in (None, checksum):
                        node_id = again.node_id
            st.update_item(item["id"], state=S.SUCCEEDED, size=size, checksum=checksum,
                           node_id=node_id, error_category=None, error_message=None)
            return S.SUCCEEDED, False
        except ResourceExhausted as e:
            st.update_item(item["id"], state=S.PENDING, error_category=e.category,
                           error_message=str(e))
            raise PauseJob(f"Paused: {e}. Free space or quota, then Resume.") from e
        except ItemError as e:
            st.update_item(item["id"], state=S.FAILED, error_category=e.category,
                           error_message=str(e))
            return S.FAILED, isinstance(e, TransientError)
        except Exception as e:  # unclassified: fail the item, never the whole job
            st.update_item(item["id"], state=S.FAILED, error_category="unknown",
                           error_message=f"{type(e).__name__}: {e}")
            return S.FAILED, False

    # ------------------------------------------------------------ rollback
    def rollback_candidates(self, job_id):
        return self.store.counts(job_id).get(S.SUCCEEDED, 0)

    def rollback(self, job_id, confirm_count):
        """Remove everything this job created (to the trashcan in Alfresco).

        `confirm_count` must equal the number of nodes affected (FR-5.5)."""
        job = self._job(job_id)
        if job["state"] == S.RUNNING and not self._is_stale(job):
            raise InvalidState("pause or cancel the job before rolling it back")
        n = self.rollback_candidates(job_id)
        if confirm_count != n:
            raise InvalidState(f"rollback affects {n} items; confirm_count must be {n}")
        target = self.target_factory(job["target"])
        done = failed = 0
        for item in self.store.items(job_id, S.SUCCEEDED, limit=10**9):
            if not item["node_id"]:
                continue
            try:
                target.delete(item["node_id"])
                self.store.update_item(item["id"], state=S.ITEM_ROLLED_BACK)
                done += 1
            except ItemError as e:
                self.store.update_item(item["id"], error_category=e.category, error_message=str(e))
                failed += 1
        state = S.ROLLED_BACK if not failed else job["state"]
        msg = f"Rolled back {done} items" + (f"; {failed} could not be removed" if failed else "")
        self.store.set_job(job_id, state=state, ended_at=self.now(), message=msg)
        return {"rolled_back": done, "failed": failed}

    # ------------------------------------------------------------- dry run
    def dry_run(self, source, target_spec, limit=1000):
        """Validate and predict outcomes without writing anything (FR-6.1)."""
        target = self.target_factory(target_spec)
        report = {"files": 0, "bytes": 0, "would_import": 0, "duplicates": 0,
                  "conflicts": 0, "invalid": 0, "unreadable": 0, "warnings": []}

        def warn(rel, msg):
            if len(report["warnings"]) < limit:
                report["warnings"].append({"path": rel, "problem": msg})

        for rel, size in scan(source):
            report["files"] += 1
            report["bytes"] += size
            problem = validate_name(rel)
            if problem:
                report["invalid"] += 1
                warn(rel, problem)
                continue
            path = Path(source) / rel
            try:
                checksum = sha256_file(path)
            except OSError as e:
                report["unreadable"] += 1
                warn(rel, f"unreadable: {e}")
                continue
            try:
                existing = target.find(rel)
            except ItemError as e:
                warn(rel, f"target check failed ({e.category}): {e}")
                continue
            if existing is None:
                report["would_import"] += 1
            elif existing.size == size and existing.checksum in (None, checksum):
                report["duplicates"] += 1
            else:
                report["conflicts"] += 1
                warn(rel, "a different file already exists at this path")
        return report

    # ------------------------------------------------------------- reports
    def summary(self, job_id):
        c = self.store.counts(job_id)
        total = sum(c.values())
        text = f"{c.get(S.SUCCEEDED, 0)} of {total} imported"
        failed = c.get(S.FAILED, 0)
        if failed:
            by_cat = ", ".join(f"{n} {cat}" for cat, n in sorted(self.store.error_counts(job_id).items()))
            text += f"; {failed} failed ({by_cat})"
        for label, key in (("skipped", S.SKIPPED), ("pending", S.PENDING),
                           ("in progress", S.IN_PROGRESS), ("rolled back", S.ITEM_ROLLED_BACK)):
            if c.get(key):
                text += f"; {c[key]} {label}"
        return text

    def write_error_report(self, job_id, fileobj):
        """CSV of failed and skipped items with a suggested fix (FR-7.2)."""
        w = csv.writer(fileobj)
        w.writerow(["path", "state", "category", "attempts", "message", "suggested_fix"])
        for state in (S.FAILED, S.SKIPPED):
            for it in self.store.items(job_id, state, limit=10**9):
                cat = it["error_category"] or "unknown"
                fix = SUGGESTED_FIX.get(cat, "") if state == S.FAILED else ""
                w.writerow([it["rel_path"], it["state"], cat, it["attempts"],
                            it["error_message"] or "", fix])
