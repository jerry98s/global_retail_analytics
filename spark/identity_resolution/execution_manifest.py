"""Required, write-once Spark attempt inputs and completion evidence."""
from __future__ import annotations

import json
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

_ATTEMPT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}\Z")
_DOCUMENTS = {"inputs", "completed", "customer_keys"}
_MISSING_OBJECT = {"NoSuchKey", "NotFound", "404"}


class ExecutionRegistry:
    """Local atomic link or conditional S3 PutObject. No overwrite fallback."""

    def __init__(self, root: str, *, s3=None):
        self.root = root.rstrip("/")
        self.uri = urlsplit(self.root) if "://" in self.root else None
        self.s3 = s3
        if not self.root or (self.uri and self.uri.scheme not in {"file", "s3", "s3a"}):
            raise ValueError(f"Unsupported execution registry: {root}")
        if self.uri and self.uri.scheme in {"s3", "s3a"} and (
            not self.uri.netloc or not self.uri.path.strip("/") or self.uri.query or self.uri.fragment
        ):
            raise ValueError("Execution registry needs a bucket and nonempty S3 prefix")

    @staticmethod
    def key(execution_id: str, document: str) -> str:
        if not _ATTEMPT_ID.fullmatch(execution_id) or document not in _DOCUMENTS:
            raise ValueError("Invalid execution ID or attempt document name")
        return f"run={execution_id}/{document}.json"

    def _client(self):
        if self.s3 is None:
            import boto3

            self.s3 = boto3.client("s3")
        return self.s3

    def _remote(self) -> bool:
        return self.uri is not None and self.uri.scheme in {"s3", "s3a"}

    def _object(self, key: str) -> dict[str, str]:
        return {"Bucket": self.uri.netloc, "Key": f"{self.uri.path.strip('/')}/{key}"}

    def _path(self, key: str) -> Path:
        if self.uri:
            if self.uri.netloc not in {"", "localhost"}:
                raise ValueError("Expected a local file URI for the execution registry")
            return Path(url2pathname(self.uri.path)) / key
        return Path(self.root) / key

    def exists(self, execution_id: str, document: str) -> bool:
        key = self.key(execution_id, document)
        if not self._remote():
            return self._path(key).is_file()
        try:
            self._client().head_object(**self._object(key))
        except Exception as exc:
            if getattr(exc, "response", {}).get("Error", {}).get("Code") in _MISSING_OBJECT:
                return False
            raise
        return True

    def write(self, execution_id: str, document: str, value: dict) -> str:
        key = self.key(execution_id, document)
        if value.get("execution_id") != execution_id or value.get("schema_version") != 1:
            raise ValueError("Attempt document identity or schema version does not match")
        data = (json.dumps(value, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
        if self._remote():
            # A network error after the put may mean it committed. Do not retry
            # under another version of this ID or remove the object.
            self._client().put_object(
                **self._object(key), Body=data, ContentType="application/json", IfNoneMatch="*"
            )
        else:
            path = self._path(key)
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as staged:
                temporary = Path(staged.name)
                try:
                    staged.write(data)
                    staged.flush()
                    os.fsync(staged.fileno())
                except BaseException:
                    staged.close()
                    temporary.unlink(missing_ok=True)
                    raise
            try:
                os.link(temporary, path)
                if os.name == "posix":
                    fd = os.open(path.parent, os.O_RDONLY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
            finally:
                temporary.unlink(missing_ok=True)
        return f"{self.root}/{key}"

    def read(self, execution_id: str, document: str) -> dict:
        key = self.key(execution_id, document)
        if self._remote():
            try:
                body = self._client().get_object(**self._object(key))["Body"]
            except Exception as exc:
                if getattr(exc, "response", {}).get("Error", {}).get("Code") in _MISSING_OBJECT:
                    raise FileNotFoundError(f"{self.root}/{key}") from exc
                raise
            try:
                data = body.read()
            finally:
                body.close()
        else:
            data = self._path(key).read_bytes()
        value = json.loads(data)
        if not isinstance(value, dict) or value.get("execution_id") != execution_id or value.get("schema_version") != 1:
            raise ValueError(f"Invalid execution document: {key}")
        return value

    def completed(self, execution_id: str) -> dict | None:
        try:
            return self.read(execution_id, "completed")
        except FileNotFoundError:
            return None


class CustomerKeyRevisions:
    """Append-only registry with a single winner per generation.

    The storage namespace differs from attempt documents. An allocation can
    survive a failed Silver publish: assigned keys are reserved, not recycled.
    No mutable pointer or read/modify/write overwrite controls allocation.
    """

    def __init__(self, root: str):
        self.store = ExecutionRegistry(root)

    @staticmethod
    def _generation_id(generation: int) -> str:
        if type(generation) is not int or generation < 1:
            raise ValueError("Invalid customer-key registry generation")
        return f"generation-{generation}"

    def read(self, generation: int) -> dict[str, int]:
        if generation == 0:
            return {}
        row = self.store.read(self._generation_id(generation), "customer_keys")
        if row.get("previous_generation") != generation - 1 or not isinstance(row.get("assignments"), dict):
            raise ValueError(f"Invalid customer-key registry revision {generation}")
        return row["assignments"]

    def head(self) -> tuple[int, dict[str, int]]:
        # Revisions are contiguous. Exponential search avoids object listing
        # (or walking the full history) on every hourly attempt.
        lo, hi = 0, 1
        while self.store.exists(self._generation_id(hi), "customer_keys"):
            lo, hi = hi, hi * 2
        while hi - lo > 1:
            mid = (lo + hi) // 2
            if self.store.exists(self._generation_id(mid), "customer_keys"):
                lo = mid
            else:
                hi = mid
        return lo, self.read(lo)

    def append(self, generation: int, previous: dict[str, int], assignments: dict[str, int]) -> int:
        if any(assignments.get(node) != key for node, key in previous.items()):
            raise ValueError("Customer-key registry cannot replace existing assignments")
        if generation > 0 and assignments == previous:
            return generation
        revision = generation + 1
        identifier = self._generation_id(revision)
        self.store.write(identifier, "customer_keys", {
            "schema_version": 1,
            "execution_id": identifier,
            "previous_generation": generation,
            "assignments": assignments,
        })
        return revision
