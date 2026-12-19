"""Import targets: where content is written.

* `AlfrescoTarget` talks to the Alfresco Core REST API (v1).
* `LocalTarget` writes to a directory. It lets you try the tool, and run the
  test suite, with no Alfresco server.

Both translate their native errors into the taxonomy in `errors.py`.
"""

import errno
import hashlib
import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .errors import (
    DataError,
    PolicyError,
    ResourceExhausted,
    SecurityError,
    TransientError,
)


@dataclass
class Existing:
    node_id: str
    size: int
    checksum: Optional[str] = None


def sha256_file(path, chunk=1024 * 1024):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


class Target:
    def find(self, rel_path) -> Optional[Existing]:
        raise NotImplementedError

    def upload(self, rel_path, local_path, checksum) -> str:
        """Create the node and return its id. Must be atomic: all or nothing."""
        raise NotImplementedError

    def delete(self, node_id) -> None:
        raise NotImplementedError


class LocalTarget(Target):
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _dest(self, rel_path):
        dest = (self.root / rel_path).resolve()
        if self.root != dest and self.root not in dest.parents:
            raise DataError(f"path escapes the target root: {rel_path}")
        return dest

    def find(self, rel_path):
        dest = self._dest(rel_path)
        if dest.is_file():
            return Existing(rel_path, dest.stat().st_size, sha256_file(dest))
        return None

    def upload(self, rel_path, local_path, checksum):
        dest = self._dest(rel_path)
        tmp = dest.with_name(dest.name + ".part")
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(local_path, tmp)
            os.replace(tmp, dest)  # atomic: no half-written file is ever visible
        except OSError as e:
            tmp.unlink(missing_ok=True)
            raise _map_oserror(e) from e
        return rel_path

    def delete(self, node_id):
        dest = self._dest(node_id)
        dest.unlink(missing_ok=True)
        parent = dest.parent
        while parent != self.root:
            try:
                parent.rmdir()  # prune folders left empty by the rollback
            except OSError:
                break
            parent = parent.parent


def _map_oserror(e):
    if e.errno in (errno.ENOSPC, errno.EDQUOT):
        return ResourceExhausted(f"no space left on target: {e}")
    if e.errno in (errno.EACCES, errno.EPERM):
        return SecurityError(f"permission denied: {e}")
    if e.errno in (errno.ENAMETOOLONG, errno.EINVAL, errno.EISDIR, errno.ENOTDIR):
        return DataError(f"invalid path: {e}")
    return TransientError(f"I/O error: {e}")


class AlfrescoTarget(Target):
    """Alfresco Core REST API v1. Credentials come from the environment
    (ALFRESCO_USER, ALFRESCO_PASSWORD) and are never stored in the job database."""

    def __init__(self, base_url, parent_id="-root-", user=None, password=None,
                 session=None, timeout=60):
        import requests

        self._requests = requests
        self.api = base_url.rstrip("/") + "/alfresco/api/-default-/public/alfresco/versions/1"
        self.parent_id = parent_id
        self.session = session or requests.Session()
        self.session.auth = (
            user or os.environ.get("ALFRESCO_USER", "admin"),
            password or os.environ.get("ALFRESCO_PASSWORD", "admin"),
        )
        self.timeout = timeout

    def _request(self, method, url, **kw):
        kw.setdefault("timeout", self.timeout)
        try:
            return self.session.request(method, url, **kw)
        except (self._requests.ConnectionError, self._requests.Timeout) as e:
            raise TransientError(f"cannot reach Alfresco: {e}") from e

    @staticmethod
    def _raise_for(resp):
        code = resp.status_code
        if code < 400:
            return
        detail = ""
        try:
            detail = resp.json().get("error", {}).get("briefSummary", "")
        except ValueError:
            detail = resp.text[:200]
        msg = f"HTTP {code}: {detail}".strip()
        if code in (401, 403):
            raise SecurityError(msg)
        if code == 507:
            raise ResourceExhausted(msg)
        if code == 409:
            raise PolicyError(msg)
        if code in (408, 429) or code >= 500:
            raise TransientError(msg)
        raise DataError(msg)

    def find(self, rel_path):
        resp = self._request(
            "GET", f"{self.api}/nodes/{self.parent_id}", params={"relativePath": rel_path}
        )
        if resp.status_code == 404:
            return None
        self._raise_for(resp)
        entry = resp.json()["entry"]
        size = (entry.get("content") or {}).get("sizeInBytes", 0)
        return Existing(entry["id"], size, None)

    def upload(self, rel_path, local_path, checksum):
        directory, _, name = rel_path.rpartition("/")
        data = {"name": name, "nodeType": "cm:content", "autoRename": "false"}
        if directory:
            data["relativePath"] = directory  # Alfresco creates missing folders
        with open(local_path, "rb") as f:
            resp = self._request(
                "POST", f"{self.api}/nodes/{self.parent_id}/children",
                data=data, files={"filedata": (name, f)},
            )
        self._raise_for(resp)
        return resp.json()["entry"]["id"]

    def delete(self, node_id):
        # permanent=false moves the node to the trashcan (FR-5.5)
        resp = self._request("DELETE", f"{self.api}/nodes/{node_id}", params={"permanent": "false"})
        if resp.status_code == 404:
            return
        self._raise_for(resp)


def target_from_spec(spec):
    """`local:/abs/dir` or `alfresco:http://host:8080#<parent node id>`."""
    kind, _, rest = spec.partition(":")
    if kind == "local":
        return LocalTarget(rest)
    if kind == "alfresco":
        url, _, parent = rest.partition("#")
        return AlfrescoTarget(url, parent or "-root-")
    raise ValueError(f"unknown target spec: {spec!r}")
