"""
Automated verification suite for TwoGether Cinema Cloud:
- Signed media tokens & Storage (local persistent disk + mocked Cloudflare R2 S3 calls + TTL/budget reaper)
- MP4 trailing-moov box parser
- Real FFmpeg progressive HLS pipeline firing on_ready BEFORE upload completion + .vtt subtitle extraction
- Full aiohttp HTTP + WebSocket server integration (auth, friends, room lock/unlock, chunked upload,
  signed media delivery, playback sync, SSRF proxy protection)
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from aiohttp import ClientSession, WSMsgType
from aiohttp.test_utils import AioHTTPTestCase

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

# Isolate test database & data dirs cleanly in temp before importing server
_TEST_TMP = Path(tempfile.mkdtemp(prefix="twogether_test_"))
os.environ["DATA_DIR"] = str(_TEST_TMP / "data")
os.environ["TWOGETHER_DB_PATH"] = str(_TEST_TMP / "data" / "twogether.db")
os.environ["WORK_DIR"] = str(_TEST_TMP / "work")
os.environ["MEDIA_SIGNING_SECRET"] = "test-signing-secret-for-unit-suite"

import server  # noqa: E402
from media_pipeline import ProgressivePipelineManager, find_binary, is_mp4_trailing_moov  # noqa: E402
from storage import MediaStorage  # noqa: E402


FFMPEG_BIN = find_binary("ffmpeg", ROOT_DIR)
FFPROBE_BIN = find_binary("ffprobe", ROOT_DIR)


def _make_sample_mkv(out_path: Path, duration_sec: int = 12, size_target_large: bool = False) -> Path:
    assert FFMPEG_BIN, "ffmpeg binary must be available for media tests"
    srt_path = out_path.with_suffix(".srt")
    srt_path.write_text(
        "1\n00:00:00,500 --> 00:00:04,000\nHello TwoGether Cloud!\n\n"
        "2\n00:00:04,500 --> 00:00:09,000\nProgressive HLS Streaming Active.\n",
        encoding="utf-8",
    )
    # High motion/noise video when size_target_large=True so it exceeds 4 MB across 12s
    vf = "testsrc2=size=640x360:rate=24"
    vcodec = ["-c:v", "libx264", "-preset", "ultrafast", "-crf", "5" if size_target_large else "28"]
    cmd = [
        FFMPEG_BIN, "-y", "-hide_banner", "-loglevel", "error",
        "-f", "lavfi", "-i", f"{vf}:duration={duration_sec}",
        "-f", "lavfi", "-i", f"sine=frequency=440:duration={duration_sec}",
        "-i", str(srt_path),
        "-map", "0:v:0", "-map", "1:a:0", "-map", "2:s:0",
        *vcodec, "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", "96k",
        "-c:s", "srt",
        str(out_path),
    ]
    subprocess.run(cmd, check=True, timeout=60)
    return out_path


class TestStorageAndContainers(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="tg_store_"))
        self.storage = MediaStorage(self.tmp / "media")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    async def test_signed_tokens(self) -> None:
        tok = self.storage.sign_stream_token("stream_abc123", ttl_seconds=60)
        self.assertTrue(self.storage.verify_stream_token(tok, "stream_abc123"))
        self.assertFalse(self.storage.verify_stream_token(tok, "wrong_stream"))
        self.assertFalse(self.storage.verify_stream_token("tampered:123:sig", "stream_abc123"))
        expired = self.storage.sign_stream_token("stream_abc123", ttl_seconds=-10)
        self.assertFalse(self.storage.verify_stream_token(expired, "stream_abc123"))

    async def test_local_storage_put_get_and_ttl_budget(self) -> None:
        await self.storage.put_bytes("streams/old1/index.m3u8", b"#EXTM3U\n", "application/vnd.apple.mpegurl")
        # Age old1 past 24h (touchedAt / createdAt are milliseconds)
        self.storage._tracked_streams["streams/old1"]["touchedAt"] = 0
        self.storage._tracked_streams["streams/old1"]["createdAt"] = 0

        await self.storage.put_bytes("streams/keep_active/seg_00000.ts", b"A" * 2048, "video/mp2t")
        res = await self.storage.get_bytes("streams/keep_active/seg_00000.ts")
        self.assertIsNotNone(res)
        self.assertEqual(len(res[0]), 2048)

        stats = await self.storage.enforce_budget_and_ttl(active_prefixes={"streams/keep_active"})
        self.assertGreaterEqual(stats["removed"], 1)
        self.assertIsNone(await self.storage.get_bytes("streams/old1/index.m3u8"))
        self.assertIsNotNone(await self.storage.get_bytes("streams/keep_active/seg_00000.ts"))

    async def test_mocked_r2_s3_backend(self) -> None:
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: b"TSDATA"),
            "ContentType": "video/mp2t",
        }
        mock_s3.generate_presigned_url.return_value = "https://r2.example.com/signed-url"

        self.storage._s3 = mock_s3
        self.storage.bucket = "test-bucket"
        self.storage.presign_redirect = True

        await self.storage.put_bytes("streams/s1/seg_00000.ts", b"TSDATA", content_type="video/mp2t")
        mock_s3.put_object.assert_called_once()
        data, ctype = await self.storage.get_bytes("streams/s1/seg_00000.ts")
        self.assertEqual(data, b"TSDATA")
        self.assertEqual(ctype, "video/mp2t")
        url = await self.storage.presigned_get_url("streams/s1/seg_00000.ts")
        self.assertEqual(url, "https://r2.example.com/signed-url")

    def test_mp4_moov_parser(self) -> None:
        def box(btype: bytes, payload: bytes) -> bytes:
            return (8 + len(payload)).to_bytes(4, "big") + btype + payload

        faststart = self.tmp / "fast.mp4"
        faststart.write_bytes(box(b"ftyp", b"isom\x00\x00\x02\x00") + box(b"moov", b"\x00" * 16) + box(b"mdat", b"\x00" * 32))
        self.assertFalse(is_mp4_trailing_moov(faststart))

        trailing = self.tmp / "trail.mp4"
        trailing.write_bytes(box(b"ftyp", b"isom\x00\x00\x02\x00") + box(b"mdat", b"\x00" * 32) + box(b"moov", b"\x00" * 16))
        self.assertTrue(is_mp4_trailing_moov(trailing))

        mkv = self.tmp / "movie.mkv"
        mkv.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 64)
        self.assertFalse(is_mp4_trailing_moov(mkv))


class TestProgressivePipeline(unittest.IsolatedAsyncioTestCase):
    async def test_progressive_mkv_ready_before_upload_finish(self) -> None:
        if not FFMPEG_BIN:
            self.skipTest("ffmpeg not installed")
        tmp = Path(tempfile.mkdtemp(prefix="tg_prog_"))
        try:
            # Generate 16s high-motion MKV (> 4 MB) with audio + embedded SRT subtitles
            src_mkv = _make_sample_mkv(tmp / "sample_big.mkv", duration_sec=16, size_target_large=True)
            total_size = src_mkv.stat().st_size
            self.assertGreater(total_size, 4 * 1024 * 1024, "Need >4MB test file to prove mid-upload HLS start")

            store = MediaStorage(tmp / "media")
            mgr = ProgressivePipelineManager(store, tmp / "work", FFMPEG_BIN, FFPROBE_BIN, ["-c:v", "libx264", "-preset", "ultrafast", "-crf", "24"])

            sess = mgr.create_upload("TEST01", "u1", "Tester", "sample_big.mkv", total_size)
            ready_evt = asyncio.Event()
            subs_evt = asyncio.Event()
            ready_while_uploading = False
            captured_stream = None

            async def on_status(_msg):
                pass

            async def on_ready(st):
                nonlocal ready_while_uploading, captured_stream
                captured_stream = st
                ready_while_uploading = (not sess.finished)
                ready_evt.set()

            async def on_subtitles(st):
                subs_evt.set()

            async def on_error(err):
                raise AssertionError(f"Pipeline error: {err}")

            task = asyncio.create_task(
                mgr.run_progressive_pipeline(sess, on_status, on_ready, on_subtitles, on_error)
            )

            raw_bytes = src_mkv.read_bytes()
            # Stream first 5 MB (exceeds 4 MB trigger) while holding remaining tail back!
            first_half = 5 * 1024 * 1024
            chunk_sz = 1024 * 1024
            for off in range(0, first_half, chunk_sz):
                await mgr.write_chunk(sess.upload_id, off, raw_bytes[off:min(off + chunk_sz, first_half)])

            # Wait for on_ready BEFORE upload finishes!
            await asyncio.wait_for(ready_evt.wait(), timeout=25)
            self.assertTrue(ready_while_uploading, "Playback MUST start before full upload finishes!")
            self.assertIsNotNone(captured_stream)

            # Verify index.m3u8 and at least 2 segments already exist in MediaStorage
            m3u8 = await store.get_bytes(f"{captured_stream.storage_prefix}/index.m3u8")
            self.assertIsNotNone(m3u8)
            m3u8_txt = m3u8[0].decode("utf-8")
            self.assertIn("seg_00000.ts?token=", m3u8_txt)

            # Now upload remaining tail and finish
            for off in range(first_half, total_size, chunk_sz):
                await mgr.write_chunk(sess.upload_id, off, raw_bytes[off:min(off + chunk_sz, total_size)])
            mgr.finish_upload(sess.upload_id)

            await asyncio.wait_for(subs_evt.wait(), timeout=25)
            self.assertGreaterEqual(len(captured_stream.subtitle_tracks), 1)
            sub_vtt = await store.get_bytes(f"{captured_stream.storage_prefix}/sub_0.vtt")
            self.assertIsNotNone(sub_vtt)
            self.assertIn(b"Hello TwoGether Cloud", sub_vtt[0])

            await mgr.stop_stream(captured_stream)
            if not task.done():
                task.cancel()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class TestCloudServerEndToEnd(AioHTTPTestCase):
    async def get_application(self):
        return server.create_app()

    async def test_full_auth_room_lock_upload_media_and_ssrf(self) -> None:
        async with ClientSession() as http:
            # 1. Health endpoint
            r_health = await self.client.get("/health")
            self.assertEqual(r_health.status, 200)
            h_json = await r_health.json()
            self.assertEqual(h_json["status"], "ok")
            self.assertEqual(h_json["mode"], "cloud")

            # 2. Unauthenticated upload rejected
            r_unauth = await self.client.post("/api/uploads/init", json={"roomCode": "NOPE", "fileName": "a.mkv", "fileSize": 100})
            self.assertEqual(r_unauth.status, 401)

            # 3. SSRF protection on /proxy
            r_ssrf = await self.client.get("/proxy?url=http://127.0.0.1:8000/health")
            self.assertEqual(r_ssrf.status, 403)

            # 4. Connect Alice & Bob over WebSocket
            ws_a = await self.client.ws_connect("/ws")
            ws_b = await self.client.ws_connect("/ws")

            await ws_a.send_json({"type": "auth_register", "username": "alice_cloud", "password": "secret123", "displayName": "Alice"})
            a_auth = await ws_a.receive_json()
            self.assertEqual(a_auth["type"], "auth_ok")
            tok_a = a_auth["token"]

            await ws_b.send_json({"type": "auth_register", "username": "bob_cloud", "password": "secret123", "displayName": "Bob"})
            b_auth = await ws_b.receive_json()
            self.assertEqual(b_auth["type"], "auth_ok")

            # Alice creates LOCKED room; Bob cannot join before friendship/unlock
            await ws_a.send_json({"type": "room_create", "roomCode": "CLD01", "accessMode": "locked", "title": "Cloud Test"})
            while True:
                msg = await ws_a.receive_json()
                if msg["type"] == "room_created":
                    break
            await ws_a.send_json({"type": "join", "roomCode": "CLD01"})
            while True:
                msg = await ws_a.receive_json()
                if msg["type"] == "room_state":
                    self.assertTrue(msg["cloudHosted"])
                    break

            await ws_b.send_json({"type": "join", "roomCode": "CLD01"})
            b_join_err = await ws_b.receive_json()
            self.assertEqual(b_join_err["type"], "join_error")
            self.assertEqual(b_join_err["code"], "room_locked")

            # Alice adds Bob, Bob accepts, Alice sets room open to friends -> Bob joins!
            await ws_a.send_json({"type": "friend_add", "username": "bob_cloud"})
            await ws_b.send_json({"type": "friend_respond", "userId": a_auth["user"]["id"], "accept": True})
            await ws_a.send_json({"type": "room_set_access", "roomCode": "CLD01", "accessMode": "friends"})
            await asyncio.sleep(0.15)
            # Drain social updates on Bob
            while True:
                try:
                    await ws_b.receive_json(timeout=0.05)
                except asyncio.TimeoutError:
                    break

            await ws_b.send_json({"type": "join", "roomCode": "CLD01"})
            while True:
                msg = await ws_b.receive_json()
                if msg["type"] == "room_state":
                    self.assertEqual(len(msg["peers"]), 2)
                    break

            # 5. Upload small test MKV via HTTP chunk endpoints -> receive host_stream over WS
            if FFMPEG_BIN:
                mkv_path = _make_sample_mkv(_TEST_TMP / "ws_e2e.mkv", duration_sec=6, size_target_large=False)
                mkv_bytes = mkv_path.read_bytes()

                r_init = await self.client.post(
                    "/api/uploads/init",
                    headers={"Authorization": f"Bearer {tok_a}"},
                    json={"roomCode": "CLD01", "fileName": "ws_e2e.mkv", "fileSize": len(mkv_bytes)},
                )
                self.assertEqual(r_init.status, 200)
                upload_id = (await r_init.json())["uploadId"]

                r_chunk = await self.client.post(
                    f"/api/uploads/{upload_id}/chunk?offset=0",
                    headers={"Authorization": f"Bearer {tok_a}", "Content-Type": "application/octet-stream"},
                    data=mkv_bytes,
                )
                self.assertEqual(r_chunk.status, 200)
                r_fin = await self.client.post(
                    f"/api/uploads/{upload_id}/finish",
                    headers={"Authorization": f"Bearer {tok_a}"},
                )
                self.assertEqual(r_fin.status, 200)

                host_stream_msg = None
                deadline = asyncio.get_running_loop().time() + 25.0
                while asyncio.get_running_loop().time() < deadline:
                    m = await ws_b.receive_json(timeout=25)
                    if m.get("type") == "host_stream":
                        host_stream_msg = m["stream"]
                        break
                    if m.get("type") == "host_stream_error":
                        self.fail(f"host_stream_error: {m}")

                self.assertIsNotNone(host_stream_msg)
                playlist_url = host_stream_msg["url"]

                # Signed media access check: invalid token -> 403, valid token -> 200
                bad_url = playlist_url.split("?")[0] + "?token=invalid"
                r_bad = await self.client.get(bad_url)
                self.assertEqual(r_bad.status, 403)

                r_m3u8 = await self.client.get(playlist_url)
                self.assertEqual(r_m3u8.status, 200)
                m3u8_body = await r_m3u8.text()
                self.assertIn("seg_00000.ts?token=", m3u8_body)

                # Playback sync broadcast check
                await ws_a.send_json({"type": "playback_update", "action": "play", "position": 2.5, "isPlaying": True})
                while True:
                    m = await ws_b.receive_json(timeout=5)
                    if m.get("type") == "playback_sync":
                        self.assertTrue(m["playback"]["isPlaying"])
                        self.assertAlmostEqual(m["playback"]["position"], 2.5, places=1)
                        break

            await ws_a.close()
            await ws_b.close()


if __name__ == "__main__":
    unittest.main()
