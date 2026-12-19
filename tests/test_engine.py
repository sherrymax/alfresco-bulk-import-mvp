import errno
import io
import os

import pytest

from bulkimport import store as S
from bulkimport.engine import Engine, Options
from bulkimport.errors import (
    InvalidState,
    JobConflict,
    SecurityError,
    TransientError,
)
from bulkimport.store import Store
from bulkimport.targets import LocalTarget, _map_oserror


class Crash(BaseException):
    """Simulates the process dying: not caught by the engine's `except Exception`."""


class FaultyTarget(LocalTarget):
    def __init__(self, root):
        super().__init__(root)
        self.uploads = 0
        self.crash_after_upload = None      # die right after upload number N
        self.transient_for = {}             # rel_path -> failures left
        self.deny = set()                   # rel_paths that raise SecurityError
        self.always_transient = False
        self.disk_full = False

    def upload(self, rel_path, local_path, checksum):
        if self.always_transient:
            raise TransientError("service unavailable")
        if self.disk_full:
            raise _map_oserror(OSError(errno.ENOSPC, "No space left on device"))
        if rel_path in self.deny:
            raise SecurityError("unknown group GROUP_X")
        if self.transient_for.get(rel_path, 0) > 0:
            self.transient_for[rel_path] -= 1
            raise TransientError("timeout")
        try:
            node = super().upload(rel_path, local_path, checksum)
        except OSError as e:  # LocalTarget maps these already; keep disk_full path simple
            raise e
        self.uploads += 1
        if self.crash_after_upload == self.uploads:
            raise Crash()
        return node


@pytest.fixture
def env(tmp_path):
    src = tmp_path / "src"
    dst = tmp_path / "dst"
    src.mkdir()
    store = Store(tmp_path / "jobs.db")
    target = FaultyTarget(dst)
    engine = Engine(store, target_factory=lambda spec: target, sleep=lambda s: None)
    return type("Env", (), dict(src=src, dst=dst, store=store, target=target, engine=engine))


def make_files(src, n, prefix="f"):
    for i in range(n):
        d = src / f"dir{i % 3}"
        d.mkdir(exist_ok=True)
        (d / f"{prefix}{i}.txt").write_text(f"content {i}")


def new_job(env, **opts):
    base = dict(batch_size=5, backoff_base=0, stale_after=3600)
    base.update(opts)
    return env.engine.create_job(env.src, "local:x", Options(**base))


def dst_files(env):
    return sorted(p for p in env.dst.rglob("*") if p.is_file())


def test_basic_import(env):
    make_files(env.src, 12)
    job = new_job(env)
    env.engine.run(job)
    assert env.store.get_job(job)["state"] == S.COMPLETED
    assert env.store.counts(job) == {S.SUCCEEDED: 12}
    assert len(dst_files(env)) == 12
    assert env.engine.summary(job) == "12 of 12 imported"


def test_rerun_is_idempotent_and_skips_duplicates(env):
    make_files(env.src, 6)
    env.engine.run(new_job(env))
    second = new_job(env)
    env.engine.run(second)
    assert env.store.counts(second) == {S.SKIPPED: 6}
    assert env.target.uploads == 6
    assert len(dst_files(env)) == 6


def test_crash_then_resume_has_no_duplicates(env):
    make_files(env.src, 20)
    job = new_job(env, stale_after=0)
    env.target.crash_after_upload = 8  # node 8 is written, then the process "dies"
    with pytest.raises(Crash):
        env.engine.run(job)
    j = env.store.get_job(job)
    assert j["state"] == S.RUNNING  # the engine never got to record anything
    assert env.store.counts(job)[S.IN_PROGRESS] == 1

    env.target.crash_after_upload = None
    env.engine.resume(job)  # stale_after=0 marks the dead run as interrupted
    assert env.store.get_job(job)["state"] == S.COMPLETED
    assert env.store.counts(job) == {S.SUCCEEDED: 20}
    assert len(dst_files(env)) == 20
    assert env.target.uploads == 20  # the orphaned node was adopted, not re-uploaded


def test_bad_data_fails_only_that_item_then_retry_failed(env):
    make_files(env.src, 9)
    (env.src / "bad?name.txt").write_text("x")
    secured = "dir0/f0.txt"
    env.target.deny = {secured}
    job = new_job(env)
    env.engine.run(job)

    j = env.store.get_job(job)
    assert j["state"] == S.COMPLETED_WITH_ERRORS
    assert env.store.counts(job)[S.SUCCEEDED] == 8
    assert env.store.error_counts(job) == {"data": 1, "security": 1}
    buf = io.StringIO()
    env.engine.write_error_report(job, buf)
    assert "bad?name.txt" in buf.getvalue() and "Create the missing user" in buf.getvalue()

    env.target.deny = set()  # the missing group is created
    env.engine.retry_failed(job)
    counts = env.store.counts(job)
    assert counts == {S.SUCCEEDED: 9, S.FAILED: 1}  # only the bad filename still fails
    assert (env.dst / secured).exists()


def test_transient_errors_retry_with_backoff(env):
    make_files(env.src, 3)
    env.target.transient_for = {"dir0/f0.txt": 2}
    sleeps = []
    env.engine.sleep = sleeps.append
    job = new_job(env, backoff_base=1.0)
    env.engine.run(job)
    item = [i for i in env.store.items(job) if i["rel_path"] == "dir0/f0.txt"][0]
    assert item["state"] == S.SUCCEEDED and item["attempts"] == 3
    assert len(sleeps) == 2 and sleeps[1] > sleeps[0] * 0.9  # exponential, with jitter


def test_transient_errors_give_up_after_max_attempts(env):
    make_files(env.src, 1)
    env.target.transient_for = {"dir0/f0.txt": 99}
    job = new_job(env, max_attempts=3)
    env.engine.run(job)
    item = env.store.items(job)[0]
    assert item["state"] == S.FAILED and item["error_category"] == "transient"
    assert item["attempts"] == 3


def test_circuit_breaker_pauses_then_resume_completes(env):
    make_files(env.src, 60)
    env.target.always_transient = True
    job = new_job(env, max_attempts=1, breaker_min_samples=10, breaker_window=20)
    env.engine.run(job)
    j = env.store.get_job(job)
    assert j["state"] == S.PAUSED and "Circuit breaker" in j["message"]
    assert env.store.counts(job).get(S.PENDING, 0) > 0  # stopped early, not 60 errors

    env.target.always_transient = False
    env.engine.retry_failed(job)  # failed items back to pending, then continue
    assert env.store.get_job(job)["state"] == S.COMPLETED
    assert env.store.counts(job) == {S.SUCCEEDED: 60}


def test_disk_full_pauses_without_losing_the_item(env):
    make_files(env.src, 10)
    env.target.disk_full = True
    job = new_job(env)
    env.engine.run(job)
    j = env.store.get_job(job)
    assert j["state"] == S.PAUSED and "Paused" in j["message"]
    assert env.store.counts(job).get(S.FAILED, 0) == 0

    env.target.disk_full = False
    env.engine.resume(job)
    assert env.store.counts(job) == {S.SUCCEEDED: 10}


def test_rollback_requires_confirmation_and_removes_only_this_job(env):
    make_files(env.src, 8)
    job = new_job(env)
    env.engine.run(job)
    with pytest.raises(InvalidState):
        env.engine.rollback(job, 3)
    assert len(dst_files(env)) == 8
    result = env.engine.rollback(job, 8)
    assert result == {"rolled_back": 8, "failed": 0}
    assert dst_files(env) == []
    assert env.store.get_job(job)["state"] == S.ROLLED_BACK


def test_rollback_leaves_pre_existing_duplicates_alone(env):
    make_files(env.src, 4)
    first = new_job(env)
    env.engine.run(first)
    second = new_job(env)
    env.engine.run(second)  # all SKIPPED duplicates: owns nothing
    assert env.engine.rollback_candidates(second) == 0
    env.engine.rollback(second, 0)
    assert len(dst_files(env)) == 4


def test_dry_run_writes_nothing_and_reports_problems(env):
    make_files(env.src, 5)
    (env.src / "ends-with-dot.").write_text("x")
    report = env.engine.dry_run(str(env.src), "local:x")
    assert report["files"] == 6 and report["would_import"] == 5 and report["invalid"] == 1
    assert dst_files(env) == []
    assert env.store.list_jobs() == []


def test_pause_request_stops_at_next_batch_and_resume_finishes(env):
    make_files(env.src, 12)
    job = new_job(env, batch_size=4)
    original = env.target.upload
    calls = {"n": 0}

    def upload_and_request_pause(rel, path, checksum):
        calls["n"] += 1
        if calls["n"] == 2:
            env.engine.request_control(job, "pause")
        return original(rel, path, checksum)

    env.target.upload = upload_and_request_pause
    env.engine.run(job)
    assert env.store.get_job(job)["state"] == S.PAUSED
    assert env.store.counts(job)[S.SUCCEEDED] == 4  # finished the current batch
    env.target.upload = original
    env.engine.resume(job)
    assert env.store.counts(job) == {S.SUCCEEDED: 12}


def test_second_job_on_same_source_and_target_is_rejected(env):
    make_files(env.src, 2)
    first = env.engine.create_job(env.src, "local:x", Options(stale_after=3600))
    env.store.set_job(first, state=S.RUNNING)
    with pytest.raises(JobConflict):
        env.engine.create_job(env.src, "local:x", Options(stale_after=3600))


def test_source_file_deleted_mid_job_is_skipped(env):
    make_files(env.src, 3)
    job = new_job(env)
    env.engine.run(job)  # scan happens in run; to test deletion, use a fresh job
    job2 = new_job(env)
    env.store.add_items(job2, [("ghost.txt", 1)])
    env.store.set_job(job2, scanned=1)
    env.engine.run(job2)
    item = env.store.items(job2)[0]
    assert item["state"] == S.SKIPPED and "missing" in item["error_message"]


def test_symlinks_are_not_followed(env, tmp_path):
    make_files(env.src, 2)
    outside = tmp_path / "secret.txt"
    outside.write_text("secret")
    os.symlink(outside, env.src / "link.txt")
    job = new_job(env)
    env.engine.run(job)
    assert env.store.counts(job) == {S.SUCCEEDED: 2}
