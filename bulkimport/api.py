"""REST API and a small status page.

Configuration (environment):
  BULKIMPORT_DB           job database file (default bulkimport.db)
  BULKIMPORT_TARGET       target spec, e.g. local:/data/out or alfresco:http://host:8080#<parentId>
  BULKIMPORT_SOURCE_ROOT  folder that import sources must live under (required)
  ALFRESCO_USER / ALFRESCO_PASSWORD   credentials for an alfresco: target

The API has no authentication in this MVP: bind to localhost or put it behind
a gateway. Sources are restricted to BULKIMPORT_SOURCE_ROOT so the API cannot
be used to read arbitrary server files.
"""

import io
import os
import threading
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, PlainTextResponse
from pydantic import BaseModel

from . import store as S
from .engine import Engine, Options
from .errors import InvalidState, JobConflict
from .store import Store


class JobRequest(BaseModel):
    source: str
    parent_id: Optional[str] = None  # alfresco targets only
    batch_size: int = 100
    max_attempts: int = 5
    duplicates: str = "skip"
    fail_fast: bool = False
    dry_run: bool = False


class RollbackRequest(BaseModel):
    confirm_count: int


PAGE = """<!doctype html><meta charset="utf-8"><title>Bulk Import</title>
<style>
body{font:14px system-ui,sans-serif;margin:24px;max-width:1100px}
table{border-collapse:collapse;width:100%}th,td{text-align:left;padding:6px 10px;border-bottom:1px solid #ddd}
.s{padding:2px 8px;border-radius:10px;background:#eee}.COMPLETED{background:#d7f5dd}
.COMPLETED_WITH_ERRORS{background:#ffe9b8}.FAILED,.CANCELLED{background:#fbd3d3}.RUNNING{background:#d6e8ff}
.PAUSED{background:#eee}button{margin-right:4px}
</style>
<h1>Bulk Import jobs</h1><p id="msg"></p>
<table><thead><tr><th>Job</th><th>State</th><th>Summary</th><th>Source</th><th>Actions</th></tr></thead>
<tbody id="rows"></tbody></table>
<script>
const rows=document.getElementById('rows'),msg=document.getElementById('msg');
async function act(id,a,body){
  const r=await fetch('/jobs/'+id+'/'+a,{method:'POST',headers:{'content-type':'application/json'},body:body?JSON.stringify(body):null});
  msg.textContent=r.ok?'':'Error: '+((await r.json()).detail||r.status);load();}
function btn(label,fn){const b=document.createElement('button');b.textContent=label;b.onclick=fn;return b;}
async function load(){
  const jobs=await (await fetch('/jobs')).json();rows.replaceChildren();
  for(const j of jobs){
    const tr=rows.insertRow();tr.insertCell().textContent=j.id;
    const s=document.createElement('span');s.className='s '+j.state;s.textContent=j.state;tr.insertCell().append(s);
    tr.insertCell().textContent=j.summary+(j.message&&j.message!==j.summary?' ('+j.message+')':'');
    tr.insertCell().textContent=j.source;const a=tr.insertCell();
    if(j.state==='RUNNING'){a.append(btn('Pause',()=>act(j.id,'pause')),btn('Cancel',()=>act(j.id,'cancel')));}
    if(['PAUSED','FAILED'].includes(j.state))a.append(btn('Resume',()=>act(j.id,'resume')));
    if(j.failed>0)a.append(btn('Retry failed',()=>act(j.id,'retry-failed')),
      Object.assign(document.createElement('a'),{href:'/jobs/'+j.id+'/errors.csv',textContent:'Error CSV'}));
    if(j.succeeded>0&&j.state!=='RUNNING'&&j.state!=='ROLLED_BACK')a.append(btn('Roll back',()=>{
      if(confirm('Move '+j.succeeded+' imported items to the trash?'))act(j.id,'rollback',{confirm_count:j.succeeded});}));
  }}
load();setInterval(load,3000);
</script>"""


def create_app(db_path=None, target_spec=None, source_root=None, engine=None):
    engine = engine or Engine(Store(db_path or os.environ.get("BULKIMPORT_DB", "bulkimport.db")))
    target_spec = target_spec or os.environ.get("BULKIMPORT_TARGET")
    root = source_root or os.environ.get("BULKIMPORT_SOURCE_ROOT")
    root = Path(root).resolve() if root else None
    app = FastAPI(title="Alfresco Bulk Import MVP", version="0.1.0")
    threads = {}

    def view(job):
        counts = engine.store.counts(job["id"])
        return {**job, "counts": counts, "summary": engine.summary(job["id"]),
                "succeeded": counts.get(S.SUCCEEDED, 0), "failed": counts.get(S.FAILED, 0)}

    def get_job(job_id):
        job = engine.store.get_job(job_id)
        if job is None:
            raise HTTPException(404, "no such job")
        return job

    def background(fn, job_id, *a):
        def work():
            try:
                fn(job_id, *a)
            except Exception as e:  # never let a worker die silently
                engine.store.set_job(job_id, state=S.FAILED_JOB, message=f"Engine error: {e}")

        t = threading.Thread(target=work, daemon=True)
        threads[job_id] = t
        t.start()

    def guarded(fn):
        try:
            return fn()
        except (InvalidState, JobConflict) as e:
            raise HTTPException(409, str(e))
        except ValueError as e:
            raise HTTPException(400, str(e))

    @app.get("/", response_class=HTMLResponse)
    def index():
        return PAGE

    @app.get("/jobs")
    def list_jobs():
        return [view(j) for j in engine.store.list_jobs()]

    @app.post("/jobs", status_code=201)
    def create_job(req: JobRequest):
        if not target_spec:
            raise HTTPException(500, "BULKIMPORT_TARGET is not configured")
        if root is None:
            raise HTTPException(500, "BULKIMPORT_SOURCE_ROOT is not configured")
        src = Path(req.source).resolve()
        if root != src and root not in src.parents:
            raise HTTPException(400, f"source must be under {root}")
        spec = target_spec
        if req.parent_id:
            if not spec.startswith("alfresco:"):
                raise HTTPException(400, "parent_id applies to alfresco targets only")
            spec = spec.split("#")[0] + "#" + req.parent_id
        if req.dry_run:
            return guarded(lambda: {"dry_run": engine.dry_run(str(src), spec)})
        opts = Options(batch_size=req.batch_size, max_attempts=req.max_attempts,
                       duplicates=req.duplicates, fail_fast=req.fail_fast)
        job_id = guarded(lambda: engine.create_job(str(src), spec, opts))
        background(engine.run, job_id)
        return view(engine.store.get_job(job_id))

    @app.get("/jobs/{job_id}")
    def job_detail(job_id: str):
        return view(get_job(job_id))

    @app.get("/jobs/{job_id}/items")
    def job_items(job_id: str, state: Optional[str] = None, limit: int = 100, offset: int = 0):
        get_job(job_id)
        return engine.store.items(job_id, state, min(limit, 1000), offset)

    @app.get("/jobs/{job_id}/errors.csv", response_class=PlainTextResponse)
    def errors_csv(job_id: str):
        get_job(job_id)
        buf = io.StringIO()
        engine.write_error_report(job_id, buf)
        return PlainTextResponse(buf.getvalue(), media_type="text/csv")

    @app.post("/jobs/{job_id}/resume")
    def resume(job_id: str):
        get_job(job_id)
        guarded(lambda: _check(engine, job_id, "resume"))
        background(engine.resume, job_id)
        return {"status": "resuming"}

    @app.post("/jobs/{job_id}/retry-failed")
    def retry_failed(job_id: str):
        get_job(job_id)
        guarded(lambda: _check(engine, job_id, "retry"))
        background(engine.retry_failed, job_id)
        return {"status": "retrying failed items"}

    @app.post("/jobs/{job_id}/pause")
    def pause(job_id: str):
        get_job(job_id)
        guarded(lambda: engine.request_control(job_id, "pause"))
        return {"status": "pause requested"}

    @app.post("/jobs/{job_id}/cancel")
    def cancel(job_id: str):
        get_job(job_id)
        guarded(lambda: engine.request_control(job_id, "cancel"))
        return {"status": "cancel requested"}

    @app.post("/jobs/{job_id}/rollback")
    def rollback(job_id: str, req: RollbackRequest):
        get_job(job_id)
        return guarded(lambda: engine.rollback(job_id, req.confirm_count))

    app.state.engine = engine
    app.state.threads = threads
    return app


def _check(engine, job_id, action):
    """Fail fast with 409 on the request thread instead of inside the worker."""
    job = engine.store.get_job(job_id)
    stale = engine._is_stale(job)
    if action == "resume" and not (job["state"] in (S.PAUSED, S.FAILED_JOB) or stale):
        raise InvalidState(f"cannot resume a job in state {job['state']}")
    if action == "retry":
        if not (job["state"] in (S.COMPLETED_WITH_ERRORS, S.PAUSED, S.FAILED_JOB) or stale):
            raise InvalidState(f"cannot retry a job in state {job['state']}")
        if not engine.store.counts(job_id).get(S.FAILED):
            raise InvalidState("the job has no failed items")
