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
_DOCUMENTS = {"inputs", "completed"}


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
                if getattr(exc, "response", {}).get("Error", {}).get("Code") in {"NoSuchKey", "NotFound", "404"}:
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
