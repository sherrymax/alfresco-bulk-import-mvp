import time

import pytest
from fastapi.testclient import TestClient

from bulkimport.api import create_app


@pytest.fixture
def client(tmp_path):
    root = tmp_path / "incoming"
    (root / "batch1").mkdir(parents=True)
    for i in range(5):
        (root / "batch1" / f"doc{i}.txt").write_text(f"doc {i}")
    app = create_app(
        db_path=tmp_path / "jobs.db",
        target_spec=f"local:{tmp_path / 'out'}",
        source_root=str(root),
    )
    return TestClient(app), root, tmp_path / "out"


def wait_done(client, job_id, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        job = client.get(f"/jobs/{job_id}").json()
        if job["state"] not in ("QUEUED", "RUNNING"):
            return job
        time.sleep(0.05)
    raise AssertionError("job did not finish")


def test_import_report_and_rollback_over_http(client):
    c, root, out = client
    r = c.post("/jobs", json={"source": str(root / "batch1")})
    assert r.status_code == 201
    job = wait_done(c, r.json()["id"])
    assert job["state"] == "COMPLETED" and job["counts"] == {"SUCCEEDED": 5}

    assert c.get(f"/jobs/{job['id']}/errors.csv").text.startswith("path,state,category")
    assert c.post(f"/jobs/{job['id']}/rollback", json={"confirm_count": 2}).status_code == 409
    ok = c.post(f"/jobs/{job['id']}/rollback", json={"confirm_count": 5})
    assert ok.json() == {"rolled_back": 5, "failed": 0}
    assert not list(out.rglob("*.txt"))


def test_source_outside_root_is_rejected(client, tmp_path):
    c, root, _ = client
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    assert c.post("/jobs", json={"source": str(outside)}).status_code == 400
    assert c.post("/jobs", json={"source": str(root / "..")}).status_code == 400


def test_dry_run_and_status_page(client):
    c, root, out = client
    r = c.post("/jobs", json={"source": str(root / "batch1"), "dry_run": True})
    assert r.json()["dry_run"]["would_import"] == 5
    assert not out.exists() or not list(out.rglob("*.txt"))
    assert "Bulk Import jobs" in c.get("/").text


def test_unknown_job_is_404(client):
    c, _, _ = client
    assert c.get("/jobs/nope").status_code == 404
    assert c.post("/jobs/nope/resume").status_code == 404
