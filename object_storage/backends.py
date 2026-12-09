"""The storage primitive required by the release protocol."""

import base64
import fcntl
import hashlib
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

MAX_OBJECT = 64_000_000


class StorageError(Exception):
    pass


class IntegrityError(StorageError):
    pass


class Conflict(StorageError):
    pass


class UncertainWrite(StorageError):
    """The backend may still commit a mutation whose response was lost."""


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: int
    modified: float


class Backend(Protocol):
    def get(self, key: str, limit: int) -> tuple[bytes, str] | None: ...
    def put(self, key: str, data: bytes, expected: str | None) -> str: ...
    def page(self, prefix: str, cursor: str | None) -> tuple[list[ObjectInfo], str | None]: ...
    def delete(self, key: str) -> None: ...


def sha256(data):
    return hashlib.sha256(data).hexdigest()


class Local:
    """POSIX filesystem with atomic rename and handoff between local processes."""

    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key):
        parts = key.split("/")
        if any(not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", part) for part in parts):
            raise ValueError(f"Invalid physical key: {key}")
        return self.root.joinpath(*parts)

    def get(self, key, limit):
        try:
            with self._path(key).open("rb") as file:
                data = file.read(limit + 1)
        except FileNotFoundError:
            return None
        if len(data) > limit:
            raise IntegrityError(f"Oversized object: {key}")
        return data, sha256(data)

    def put(self, key, data, expected):
        path = self._path(key)
        with (self.root / ".cas.lock").open("ab") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            match = self.get(key, MAX_OBJECT)
            if (None if match is None else match[1]) != expected:
                raise Conflict(f"Conditional write failed: {key}")
            # Persist newly created directories before a pointer can refer to them.
            directory = self.root
            for part in path.parent.relative_to(self.root).parts:
                child = directory / part
                child.mkdir(exist_ok=True)
                self._sync(directory)
                directory = child
            fd, temporary = tempfile.mkstemp(prefix=".write-", dir=path.parent)
            try:
                with os.fdopen(fd, "wb") as file:
                    file.write(data)
                    file.flush()
                    os.fsync(file.fileno())
                os.replace(temporary, path)
                try:
                    self._sync(path.parent)
                except OSError as exc:
                    raise UncertainWrite(f"Could not sync {key}") from exc
            finally:
                Path(temporary).unlink(missing_ok=True)
        return sha256(data)

    @staticmethod
    def _sync(path):
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def page(self, prefix, cursor):
        directory = self._path(prefix.rstrip("/"))
        keys = sorted(
            path.relative_to(self.root).as_posix()
            for path in directory.rglob("*")
            if path.is_file() and not path.name.startswith(".")
        )
        batch = [key for key in keys if cursor is None or key > cursor][:1001]
        objects = []
        for key in batch[:1000]:
            stat = self._path(key).stat()
            objects.append(ObjectInfo(key, stat.st_size, stat.st_mtime))
        return objects, batch[999] if len(batch) > 1000 else None

    def delete(self, key):
        path = self._path(key)
        path.unlink(missing_ok=True)
        self._sync(path.parent)


class S3:
    """Single-part, strongly consistent S3 storage with conditional PutObject."""

    def __init__(self, client, bucket):
        self.client = client
        self.bucket = bucket

    @classmethod
    def connect(cls, bucket, endpoint, region="auto", credentials=None):
        import boto3
        from botocore.config import Config

        config = Config(
            connect_timeout=5,
            read_timeout=20,
            retries={"total_max_attempts": 1},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            s3={"addressing_style": "path"},
        )
        client = boto3.client(
            "s3", endpoint_url=endpoint, region_name=region, config=config,
            **(credentials or {}),
        )
        return cls(client, bucket)

    def get(self, key, limit):
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"NoSuchKey", "NotFound", "404"}:
                return None
            raise StorageError(f"S3 GET failed for {key}: {exc.response['Error']['Code']}") from exc
        except BotoCoreError as exc:
            raise StorageError(f"S3 GET failed for {key}: {type(exc).__name__}") from exc
        body = response["Body"]
        try:
            if response["ContentLength"] > limit:
                raise IntegrityError(f"Oversized object: {key}")
            data = body.read(limit + 1)
        except BotoCoreError as exc:
            raise StorageError(f"S3 response interrupted for {key}: {type(exc).__name__}") from exc
        finally:
            body.close()
        if len(data) != response["ContentLength"] or len(data) > limit:
            raise IntegrityError(f"Truncated or oversized object: {key}")
        return data, response["ETag"]

    def put(self, key, data, expected):
        from botocore.exceptions import ClientError

        conditions = {"IfNoneMatch": "*"} if expected is None else {"IfMatch": expected}
        cache = "no-store" if key.endswith("/state.json") else "private, immutable, max-age=31536000"
        content_md5 = base64.b64encode(hashlib.md5(data, usedforsecurity=False).digest()).decode("ascii")
        try:
            response = self.client.put_object(
                Bucket=self.bucket, Key=key, Body=data, CacheControl=cache,
                StorageClass="STANDARD", ContentMD5=content_md5, **conditions,
            )
            return response["ETag"]
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {
                "PreconditionFailed", "ConditionalRequestConflict", "412",
            }:
                raise Conflict(f"Conditional write failed: {key}") from exc
            raise UncertainWrite(f"S3 PUT outcome unconfirmed: {key}") from exc
        except Exception as exc:
            raise UncertainWrite(f"S3 PUT outcome unconfirmed: {key}") from exc

    def page(self, prefix, cursor):
        from botocore.exceptions import BotoCoreError, ClientError

        request = {"Bucket": self.bucket, "Prefix": prefix}
        if cursor is not None:
            request["ContinuationToken"] = cursor
        try:
            response = self.client.list_objects_v2(**request)
        except ClientError as exc:
            raise StorageError(f"S3 LIST failed: {exc.response['Error']['Code']}") from exc
        except BotoCoreError as exc:
            raise StorageError(f"S3 LIST failed: {type(exc).__name__}") from exc
        objects = [
            ObjectInfo(row["Key"], row["Size"], row["LastModified"].timestamp())
            for row in response.get("Contents", [])
        ]
        return objects, response["NextContinuationToken"] if response["IsTruncated"] else None

    def delete(self, key):
        try:
            self.client.delete_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            raise UncertainWrite(f"S3 DELETE outcome unconfirmed: {key}") from exc
