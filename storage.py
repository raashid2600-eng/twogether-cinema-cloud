"""
TwoGether Cloud Persistent Storage & Signed Media Access
Supports Cloudflare R2 / S3-compatible object storage with automatic local disk fallback,
room-scoped HMAC media tokens, and automatic TTL + storage-budget cleanup.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import mimetypes
import os
import secrets
import shutil
import time
from pathlib import Path
from typing import Any

log = logging.getLogger("twogether.storage")

try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import ClientError
except ImportError:  # pragma: no cover
    boto3 = None
    BotoConfig = None
    ClientError = Exception


def _now_ms() -> int:
    return int(time.time() * 1000)


def _read_bytes_retry(path: Path, attempts: int = 8) -> bytes:
    last_err: Exception | None = None
    for idx in range(attempts):
        try:
            return path.read_bytes()
        except PermissionError as exc:
            last_err = exc
            time.sleep(0.025 * (idx + 1))
    if last_err:
        raise last_err
    return path.read_bytes()


def guess_content_type(key: str) -> str:
    ext = Path(key).suffix.lower()
    if ext == ".m3u8":
        return "application/vnd.apple.mpegurl; charset=utf-8"
    if ext == ".ts":
        return "video/mp2t"
    if ext == ".vtt":
        return "text/vtt; charset=utf-8"
    if ext == ".mp4":
        return "video/mp4"
    if ext == ".mkv":
        return "video/x-matroska"
    mime, _ = mimetypes.guess_type(key)
    return mime or "application/octet-stream"


class MediaStorage:
    """Unified async media storage across Cloudflare R2 / S3 and local persistent disk."""

    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.media_dir = data_dir / "media"
        self.media_dir.mkdir(parents=True, exist_ok=True)

        self.signing_secret = (
            os.environ.get("MEDIA_SIGNING_SECRET") or secrets.token_urlsafe(32)
        ).encode("utf-8")
        self.ttl_ms = max(1, int(os.environ.get("STREAM_TTL_HOURS", "24"))) * 3600 * 1000
        self.max_storage_bytes = max(
            512 * 1024 * 1024,
            int(float(os.environ.get("STORAGE_MAX_GB", "9.0")) * (1024 ** 3)),
        )
        self.presign_redirect = os.environ.get("R2_PRESIGN_REDIRECT", "1") == "1"

        account_id = os.environ.get("R2_ACCOUNT_ID", "").strip()
        endpoint = os.environ.get("S3_ENDPOINT_URL", "").strip()
        if not endpoint and account_id:
            endpoint = f"https://{account_id}.r2.cloudflarestorage.com"

        self.bucket = (os.environ.get("R2_BUCKET") or os.environ.get("S3_BUCKET") or "").strip()
        access_key = (os.environ.get("R2_ACCESS_KEY_ID") or os.environ.get("AWS_ACCESS_KEY_ID") or "").strip()
        secret_key = (os.environ.get("R2_SECRET_ACCESS_KEY") or os.environ.get("AWS_SECRET_ACCESS_KEY") or "").strip()
        region = (os.environ.get("S3_REGION") or "auto").strip()

        self._s3 = None
        self.backend_name = "local"
        if boto3 and endpoint and self.bucket and access_key and secret_key:
            self._s3 = boto3.client(
                "s3",
                endpoint_url=endpoint,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                region_name=region,
                config=BotoConfig(signature_version="s3v4", retries={"max_attempts": 3}),
            )
            self.backend_name = "r2"

        # Tracks created streams/files for LRU + TTL eviction: {prefix: {"createdAt": ms, "bytes": int}}
        self._tracked_streams: dict[str, dict[str, int]] = {}

    @property
    def is_cloud_object_store(self) -> bool:
        return self._s3 is not None

    def mark_stream(self, prefix: str, add_bytes: int = 0) -> None:
        entry = self._tracked_streams.setdefault(prefix, {"createdAt": _now_ms(), "bytes": 0})
        entry["bytes"] += max(0, add_bytes)
        entry["touchedAt"] = _now_ms()

    def sign_media_token(self, room_code: str, stream_id: str, ttl_seconds: int = 43200) -> str:
        exp = int(time.time()) + ttl_seconds
        msg = f"{room_code}:{stream_id}:{exp}".encode("utf-8")
        sig = hmac.new(self.signing_secret, msg, hashlib.sha256).hexdigest()[:28]
        return f"{exp}.{sig}"

    def verify_media_token(self, token: str, stream_id: str, room_code: str | None = None) -> bool:
        if not token or "." not in token or not stream_id:
            return False
        exp_str, _, sig = token.partition(".")
        if not exp_str.isdigit():
            return False
        exp = int(exp_str)
        if exp < int(time.time()):
            return False
        if room_code:
            expected = hmac.new(
                self.signing_secret,
                f"{room_code}:{stream_id}:{exp}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()[:28]
            return hmac.compare_digest(sig, expected)
        # Allow validating against any active prefix match token when room_code isn't in path
        # Only used if room_code is passed inside token check; caller supplies room_code from room lookup.
        return False

    def sign_stream_token(self, stream_id: str, ttl_seconds: int = 43200) -> str:
        exp = int(time.time()) + ttl_seconds
        msg = f"stream:{stream_id}:{exp}".encode("utf-8")
        sig = hmac.new(self.signing_secret, msg, hashlib.sha256).hexdigest()[:32]
        return f"{exp}.{sig}"

    def verify_stream_token(self, token: str, stream_id: str) -> bool:
        if not token or "." not in token or not stream_id:
            return False
        exp_str, _, sig = token.partition(".")
        if not exp_str.isdigit():
            return False
        exp = int(exp_str)
        if exp < int(time.time()):
            return False
        expected = hmac.new(
            self.signing_secret,
            f"stream:{stream_id}:{exp}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()[:32]
        return hmac.compare_digest(sig, expected)

    def _local_path(self, key: str) -> Path:
        clean = key.lstrip("/").replace("..", "")
        target = (self.media_dir / clean).resolve()
        root = self.media_dir.resolve()
        if root not in target.parents and target != root:
            raise ValueError("Invalid storage key")
        return target

    async def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str | None = None,
        cache_control: str = "public, max-age=3600",
    ) -> None:
        ctype = content_type or guess_content_type(key)
        prefix = key.split("/", 2)[:2]
        if len(prefix) == 2:
            self.mark_stream("/".join(prefix), len(data))

        if self._s3:
            await asyncio.to_thread(
                self._s3.put_object,
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType=ctype,
                CacheControl=cache_control,
            )
            return

        dest = self._local_path(key)

        def _write():
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp = dest.with_name(f".{dest.name}.tmp")
            tmp.write_bytes(data)
            os.replace(tmp, dest)

        await asyncio.to_thread(_write)

    async def put_file(
        self,
        key: str,
        src_path: Path,
        content_type: str | None = None,
        cache_control: str = "public, max-age=3600",
    ) -> int:
        data = await asyncio.to_thread(_read_bytes_retry, src_path)
        await self.put_bytes(key, data, content_type=content_type, cache_control=cache_control)
        return len(data)

    async def get_bytes(self, key: str) -> tuple[bytes, str] | None:
        ctype = guess_content_type(key)
        if self._s3:
            def _fetch():
                try:
                    resp = self._s3.get_object(Bucket=self.bucket, Key=key)
                    return resp["Body"].read(), resp.get("ContentType") or ctype
                except ClientError as exc:
                    code = str((exc.response or {}).get("Error", {}).get("Code", ""))
                    if code in ("NoSuchKey", "404", "NotFound"):
                        return None
                    raise

            return await asyncio.to_thread(_fetch)

        path = self._local_path(key)
        if not path.is_file():
            return None
        try:
            data = await asyncio.to_thread(_read_bytes_retry, path)
            return data, ctype
        except FileNotFoundError:
            return None

    async def presigned_get_url(self, key: str, expires_in: int = 3600) -> str | None:
        if not (self._s3 and self.presign_redirect):
            return None

        def _sign() -> str:
            return self._s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": self.bucket, "Key": key},
                ExpiresIn=expires_in,
            )

        return await asyncio.to_thread(_sign)

    async def delete_prefix(self, prefix: str) -> int:
        self._tracked_streams.pop(prefix.rstrip("/"), None)
        if self._s3:
            def _del_s3() -> int:
                deleted = 0
                paginator = self._s3.get_paginator("list_objects_v2")
                for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
                    objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
                    if objs:
                        self._s3.delete_objects(Bucket=self.bucket, Delete={"Objects": objs})
                        deleted += len(objs)
                return deleted

            return await asyncio.to_thread(_del_s3)

        target = self._local_path(prefix)
        if target.is_dir():
            await asyncio.to_thread(shutil.rmtree, target, True)
            return 1
        if target.is_file():
            target.unlink(missing_ok=True)
            return 1
        return 0

    async def enforce_budget_and_ttl(self, active_prefixes: set[str] | None = None) -> dict[str, int]:
        active = active_prefixes or set()
        now = _now_ms()
        removed = 0

        # 1. TTL cleanup of tracked prefixes
        for pfx, meta in list(self._tracked_streams.items()):
            if pfx in active:
                continue
            if now - meta.get("touchedAt", meta.get("createdAt", now)) > self.ttl_ms:
                removed += await self.delete_prefix(pfx)

        # 2. Local disk sweep for orphaned folders older than TTL
        if not self._s3:
            streams_root = self.media_dir / "streams"
            if streams_root.is_dir():
                for child in list(streams_root.iterdir()):
                    pfx = f"streams/{child.name}"
                    if pfx in active:
                        continue
                    try:
                        age_ms = now - int(child.stat().st_mtime * 1000)
                        if age_ms > self.ttl_ms:
                            await asyncio.to_thread(shutil.rmtree, child, True)
                            self._tracked_streams.pop(pfx, None)
                            removed += 1
                    except Exception:
                        pass

        # 3. LRU eviction if total tracked storage approaches free-tier cap
        total_bytes = sum(m.get("bytes", 0) for m in self._tracked_streams.values())
        if total_bytes > self.max_storage_bytes:
            victims = sorted(
                ((pfx, m) for pfx, m in self._tracked_streams.items() if pfx not in active),
                key=lambda kv: kv[1].get("touchedAt", kv[1].get("createdAt", 0)),
            )
            for pfx, m in victims:
                if total_bytes <= int(self.max_storage_bytes * 0.8):
                    break
                removed += await self.delete_prefix(pfx)
                total_bytes -= m.get("bytes", 0)

        return {"removed": removed, "trackedBytes": max(0, total_bytes)}
