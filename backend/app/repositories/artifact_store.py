"""Artifact stores: local filesystem and MinIO (S3-compatible).

The local store is used on Windows without Docker; MinIO is used in production
through the team's `resident_appeal_net`. Only one store is authoritative at a
time, selected by ``ARTIFACT_STORE``.
"""
from __future__ import annotations

import hashlib
import re
from pathlib import Path

SAFE_KEY = re.compile(r"^[A-Za-z0-9._/-]+$")


def _check_key(key: str) -> str:
    if not SAFE_KEY.match(key) or ".." in key.split("/"):
        raise ValueError(f"unsafe artifact key: {key!r}")
    return key


class LocalArtifactStore:
    def __init__(self, root: Path) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        path = (self.root / _check_key(key)).resolve()
        try:
            path.relative_to(self.root)
        except ValueError as exc:
            raise ValueError(f"artifact key escapes root: {key!r}") from exc
        return path

    def put(self, key: str, content: bytes) -> tuple[int, str]:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return len(content), hashlib.sha256(content).hexdigest()

    def get(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return self._path(key).exists()


class MinioArtifactStore:
    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        bucket: str,
        secure: bool = False,
    ) -> None:
        try:
            from minio import Minio  # type: ignore
        except Exception as exc:  # noqa: BLE001
            raise SystemExit(
                "the minio package is required for ARTIFACT_STORE=minio; "
                "install it in the production image only"
            ) from exc
        self.bucket = bucket
        self._client = Minio(
            endpoint.replace("http://", "").replace("https://", ""),
            access_key=access_key,
            secret_key=secret_key,
            secure=secure,
        )
        if not self._client.bucket_exists(bucket):
            self._client.make_bucket(bucket)

    def put(self, key: str, content: bytes) -> tuple[int, str]:
        import io

        _check_key(key)
        self._client.put_object(
            self.bucket, key, io.BytesIO(content), length=len(content),
            content_type="application/octet-stream",
        )
        return len(content), hashlib.sha256(content).hexdigest()

    def get(self, key: str) -> bytes:
        _check_key(key)
        response = self._client.get_object(self.bucket, key)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def exists(self, key: str) -> bool:
        _check_key(key)
        try:
            self._client.stat_object(self.bucket, key)
            return True
        except Exception:  # noqa: BLE001
            return False
