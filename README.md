# Alfresco Bulk Import MVP

A resumable, recoverable bulk import tool for Alfresco. It implements **Phase 1 ("Safe core")** of the Bulk Import requirements specification: a failure part-way through a load is detected, bounded, resumable, and reversible.

> **Status: MVP.** The engine, CLI, and REST API are covered by 19 automated tests that run against a local-directory target. The Alfresco REST target (`AlfrescoTarget`) is written against the Alfresco Core REST API v1 but **has not yet been run against a live Alfresco server**. Try it on a non-production instance first.

## What it does

| Capability | Spec | How |
|---|---|---|
| Durable job and item state | FR-1.x | SQLite; every transition is committed immediately |
| Idempotent re-runs, no duplicates | FR-2.x | Target is checked before every write; nodes left by an interrupted attempt are adopted |
| Checkpoint, resume after a crash | FR-3.x | Interrupted jobs are detected by a stale heartbeat; `IN_PROGRESS` items are re-evaluated |
| Error classification and retry | FR-4.x | transient (retry with backoff), data, security, policy; circuit breaker pauses on a high transient failure rate |
| Retry failed only | FR-5.1 | `retry-failed` |
| Rollback by job | FR-5.3, 5.5 | Needs a typed confirmation count; Alfresco deletes go to the trashcan |
| Dry run | FR-6.1 | Validates names, readability, duplicates; writes nothing |
| Operator feedback | FR-7.x | Plain-language summary, error CSV with suggested fixes, status page |
| Pause, cancel, single active job per source and target | FR-3.5, FR-8.1 | `pause`, `cancel`, conflict check |

Not in this MVP (later phases in the spec): quarantine, reconciliation report, scheduling and throttling, metadata mapping and manifests, ACL import, Records Management, version history, S3/SFTP sources, parallel workers, webhooks and email notifications, a custom Alfresco aspect for batch tagging (rollback currently uses the job database to know which nodes it created).

## Install

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

## Try it with no Alfresco server

```bash
bulkimport import ./my-files --target-dir ./out --dry-run   # validate only
bulkimport import ./my-files --target-dir ./out             # import
bulkimport status                                           # list jobs
bulkimport report <job_id> -o errors.csv                    # failed and skipped items
bulkimport retry-failed <job_id>                            # after fixing the cause
bulkimport rollback <job_id>                                # asks you to type the item count
```

If a run is killed (Ctrl+C, crash, reboot), continue it with `bulkimport resume <job_id>`. Nothing is duplicated.

## Import into Alfresco

```bash
export ALFRESCO_USER=admin ALFRESCO_PASSWORD=...      # never stored in the job database
bulkimport import ./my-files \
  --alfresco-url http://localhost:8080 --parent-id <target folder nodeId>
```

Folders are created under the parent as needed (`relativePath` on the create-node call). Duplicate detection compares size only, because the REST API does not expose a content hash.

## REST API and status page

```bash
export BULKIMPORT_TARGET="alfresco:http://localhost:8080#<parent nodeId>"   # or local:/abs/dir
export BULKIMPORT_SOURCE_ROOT=/data/incoming        # sources must be under this folder
bulkimport serve                                     # http://127.0.0.1:8000
```

| Method and path | Purpose |
|---|---|
| `POST /jobs` | `{"source": "...", "dry_run": false}` starts a job (or returns a dry-run report) |
| `GET /jobs`, `GET /jobs/{id}` | state, counts, summary |
| `GET /jobs/{id}/items?state=FAILED` | item detail |
| `GET /jobs/{id}/errors.csv` | error report |
| `POST /jobs/{id}/resume`, `retry-failed`, `pause`, `cancel` | recovery and control |
| `POST /jobs/{id}/rollback` | `{"confirm_count": N}` must equal the number of items affected |

**Security:** the API has no authentication in this MVP. It binds to `127.0.0.1` by default; keep it there or put it behind an authenticating gateway. Import sources are restricted to `BULKIMPORT_SOURCE_ROOT`, and symlinks in sources are not followed.

## Job and item states

Job: `QUEUED`, `RUNNING`, `PAUSED`, `COMPLETED`, `COMPLETED_WITH_ERRORS`, `FAILED`, `CANCELLED`, `ROLLED_BACK`.
Item: `PENDING`, `IN_PROGRESS`, `SUCCEEDED`, `FAILED`, `SKIPPED`, `QUARANTINED` (reserved), plus `ROLLED_BACK`.

The CLI exits non-zero for `COMPLETED_WITH_ERRORS` and `FAILED`, so scripts notice partial failures.

## Behaviour worth knowing

* The circuit breaker counts **transient** failures only (default: more than 20% of the last 100 items, after at least 20 items). Bad files do not trip it.
* Disk-full or quota errors pause the job and put the item back to `PENDING`; they never fail items one by one.
* A node found at the target with identical content is adopted as ours only if this item was attempted before; otherwise it is `SKIPPED (duplicate)` and a rollback leaves it alone.
* Resume of a crashed `RUNNING` job is allowed once its heartbeat is older than `stale_after` (default 60 s).

## Layout

```
bulkimport/store.py    SQLite job and item store
bulkimport/engine.py   run, resume, retry, rollback, dry run, reports
bulkimport/targets.py  AlfrescoTarget (REST v1) and LocalTarget
bulkimport/errors.py   error taxonomy
bulkimport/cli.py      command line
bulkimport/api.py      FastAPI app and status page
tests/                 engine and API tests (fault injection, crash simulation)
```
