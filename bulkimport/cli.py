"""Command-line interface.

    bulkimport import ./files --target-dir ./out            # try it locally
    bulkimport import ./files --alfresco-url http://localhost:8080 --parent-id <nodeId>
    bulkimport status | resume | retry-failed | rollback | report | pause | cancel
    bulkimport serve                                          # REST API + status page
"""

import argparse
import os
import sys
from pathlib import Path

from . import store as S
from .engine import Engine, Options
from .errors import InvalidState, JobConflict
from .store import Store

DEFAULT_DB = "bulkimport.db"


def _target_spec(args):
    if args.target_dir:
        return f"local:{Path(args.target_dir).resolve()}"
    if args.alfresco_url:
        return f"alfresco:{args.alfresco_url}#{args.parent_id}"
    sys.exit("error: give --target-dir, or --alfresco-url (with --parent-id)")


def _print_job(engine, job):
    print(f"job      {job['id']}")
    print(f"state    {job['state']}")
    print(f"source   {job['source']}")
    print(f"target   {job['target']}")
    print(f"summary  {engine.summary(job['id'])}")
    if job["message"] and job["message"] != engine.summary(job["id"]):
        print(f"note     {job['message']}")


def build_parser():
    p = argparse.ArgumentParser(prog="bulkimport", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--db", default=os.environ.get("BULKIMPORT_DB", DEFAULT_DB),
                   help="job database file (default: %(default)s)")
    sub = p.add_subparsers(dest="cmd", required=True)

    imp = sub.add_parser("import", help="import a folder")
    imp.add_argument("source")
    imp.add_argument("--target-dir")
    imp.add_argument("--alfresco-url")
    imp.add_argument("--parent-id", default="-root-")
    imp.add_argument("--batch-size", type=int, default=100)
    imp.add_argument("--max-attempts", type=int, default=5)
    imp.add_argument("--duplicates", choices=["skip", "fail"], default="skip")
    imp.add_argument("--fail-fast", action="store_true")
    imp.add_argument("--dry-run", action="store_true", help="validate only; write nothing")

    for name, helptext in (("resume", "continue an interrupted or paused job"),
                           ("retry-failed", "re-run only the failed items"),
                           ("pause", "pause a running job at the next batch"),
                           ("cancel", "cancel a job"),
                           ("report", "write the error report CSV"),
                           ("rollback", "remove everything a job created")):
        sp = sub.add_parser(name, help=helptext)
        sp.add_argument("job_id")
        if name == "report":
            sp.add_argument("-o", "--output", help="CSV file (default: stdout)")
        if name == "rollback":
            sp.add_argument("--yes", action="store_true", help="skip the confirmation prompt")

    st = sub.add_parser("status", help="show one job, or list all jobs")
    st.add_argument("job_id", nargs="?")

    sv = sub.add_parser("serve", help="run the REST API and status page")
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8000)
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.cmd == "serve":
        import uvicorn
        from .api import create_app

        uvicorn.run(create_app(db_path=args.db), host=args.host, port=args.port)
        return 0

    engine = Engine(Store(args.db))
    try:
        return _dispatch(engine, args)
    except (InvalidState, JobConflict, ValueError, KeyError) as e:
        print(f"error: {e.args[0] if e.args else e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\ninterrupted; the job can be resumed with: bulkimport resume <job_id>",
              file=sys.stderr)
        return 130


def _dispatch(engine, args):
    store = engine.store
    if args.cmd == "import":
        spec = _target_spec(args)
        if args.dry_run:
            rep = engine.dry_run(args.source, spec)
            warnings = rep.pop("warnings")
            print("dry run (nothing was written):")
            for k, v in rep.items():
                print(f"  {k:12} {v}")
            for w in warnings[:20]:
                print(f"  ! {w['path']}: {w['problem']}")
            if len(warnings) > 20:
                print(f"  ... and {len(warnings) - 20} more")
            return 1 if rep["invalid"] or rep["unreadable"] or rep["conflicts"] else 0
        opts = Options(batch_size=args.batch_size, max_attempts=args.max_attempts,
                       duplicates=args.duplicates, fail_fast=args.fail_fast)
        job_id = engine.create_job(args.source, spec, opts)
        print(f"started job {job_id}")
        args.job_id = job_id
        engine.run(job_id)
    elif args.cmd == "resume":
        engine.resume(args.job_id)
    elif args.cmd == "retry-failed":
        engine.retry_failed(args.job_id)
    elif args.cmd in ("pause", "cancel"):
        engine.request_control(args.job_id, args.cmd)
    elif args.cmd == "report":
        if args.output:
            with open(args.output, "w", newline="") as f:
                engine.write_error_report(args.job_id, f)
            print(f"wrote {args.output}")
        else:
            engine.write_error_report(args.job_id, sys.stdout)
        return 0
    elif args.cmd == "rollback":
        n = engine.rollback_candidates(args.job_id)
        if not args.yes:
            ans = input(f"This moves {n} imported items to the trash. Type {n} to confirm: ")
            if ans.strip() != str(n):
                print("aborted")
                return 1
        print(engine.rollback(args.job_id, n))
    elif args.cmd == "status" and not args.job_id:
        for j in store.list_jobs():
            print(f"{j['id']}  {j['state']:22} {engine.summary(j['id'])}")
        return 0
    job = store.get_job(args.job_id)
    if job is None:
        print("error: no such job", file=sys.stderr)
        return 2
    _print_job(engine, job)
    return 0 if job["state"] in (S.COMPLETED, S.ROLLED_BACK, S.PAUSED, S.CANCELLED, S.RUNNING,
                                 S.QUEUED) else 1


if __name__ == "__main__":
    sys.exit(main())
