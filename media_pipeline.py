"""
TwoGether Cloud Progressive Upload & Streaming HLS Pipeline
Streams browser uploads into FFmpeg HLS segmentation while progressively publishing
each completed .ts segment and updated index.m3u8 to persistent cloud storage (R2/S3 or local),
allowing playback to begin within seconds without waiting for full conversion.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import shutil
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

from storage import MediaStorage, _read_bytes_retry

log = logging.getLogger("twogether.pipeline")

ALLOWED_VIDEO_EXTS = {
    ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts", ".flv", ".wmv", ".ogv"
}
STREAMABLE_PIPE_EXTS = {".mkv", ".webm", ".ts", ".avi", ".flv", ".ogv"}

LANG_NAMES = {
    "eng": "English", "en": "English",
    "hin": "Hindi", "hi": "Hindi",
    "tam": "Tamil", "ta": "Tamil",
    "tel": "Telugu", "te": "Telugu",
    "mal": "Malayalam", "ml": "Malayalam",
    "kan": "Kannada", "kn": "Kannada",
    "ben": "Bengali", "bn": "Bengali",
    "mar": "Marathi", "mr": "Marathi",
    "pan": "Punjabi", "pa": "Punjabi",
    "jpn": "Japanese", "ja": "Japanese",
    "kor": "Korean", "ko": "Korean",
    "spa": "Spanish", "es": "Spanish",
    "fre": "French", "fra": "French", "fr": "French",
    "ger": "German", "deu": "German", "de": "German",
    "ita": "Italian", "it": "Italian",
    "rus": "Russian", "ru": "Russian",
    "chi": "Chinese", "zho": "Chinese", "zh": "Chinese",
    "ara": "Arabic", "ar": "Arabic",
    "und": "Default",
}


def find_binary(name: str, base_dir: Path | None = None) -> str | None:
    exe = f"{name}.exe" if os.name == "nt" else name
    candidates = []
    if base_dir:
        candidates.append(base_dir / "bin" / exe)
    candidates.extend([
        Path.cwd() / "bin" / exe,
        Path.home() / "OneDrive" / "Desktop" / "tele" / "bin" / exe,
        Path.home() / "Desktop" / "tele" / "bin" / exe,
    ])
    for c in candidates:
        if c.is_file():
            return str(c)
    return shutil.which(name)


def detect_h264_encoder(ffmpeg_bin: str | None) -> list[str]:
    if not ffmpeg_bin:
        return []
    try:
        out = subprocess.check_output(
            [ffmpeg_bin, "-hide_banner", "-encoders"],
            stderr=subprocess.STDOUT,
            text=True,
            timeout=5,
        )
        for enc, extra in (
            ("h264_nvenc", ["-preset", "p4", "-rc", "vbr", "-cq", "26", "-b:v", "1100k"]),
            ("h264_qsv", ["-preset", "veryfast", "-b:v", "1100k"]),
            ("h264_amf", ["-quality", "speed", "-rc", "vbr_peak", "-b:v", "1100k"]),
        ):
            if enc in out:
                probe = subprocess.run(
                    [
                        ffmpeg_bin, "-hide_banner", "-loglevel", "error",
                        "-f", "lavfi", "-i", "color=c=black:s=64x64:d=0.1",
                        "-pix_fmt", "yuv420p", "-c:v", enc, "-f", "null", "-",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                )
                if probe.returncode == 0:
                    return ["-c:v", enc, *extra]
    except Exception:
        pass
    return ["-c:v", "libx264", "-preset", "veryfast", "-crf", "24"]


def sanitize_filename(name: str) -> str:
    clean = re.sub(r"[^a-zA-Z0-9._ -]", "_", Path(name or "movie.mp4").name).strip(" .")
    return clean[:120] or "movie.mp4"


def is_mp4_trailing_moov(path: Path) -> bool:
    """Return True if an MP4/MOV file has mdat before moov (not pipe-streamable until upload completes)."""
    ext = path.suffix.lower()
    if ext in STREAMABLE_PIPE_EXTS:
        return False
    if ext not in (".mp4", ".mov", ".m4v"):
        return False
    try:
        with path.open("rb") as fh:
            pos = 0
            limit = min(path.stat().st_size, 16 * 1024 * 1024)
            while pos + 8 <= limit:
                fh.seek(pos)
                hdr = fh.read(8)
                if len(hdr) < 8:
                    break
                size = int.from_bytes(hdr[:4], "big")
                box_type = hdr[4:8]
                if size == 1:
                    ext_hdr = fh.read(8)
                    if len(ext_hdr) < 8:
                        break
                    size = int.from_bytes(ext_hdr, "big")
                elif size == 0:
                    break
                if size < 8:
                    break
                if box_type == b"moov":
                    return False
                if box_type == b"mdat":
                    return True
                pos += size
    except Exception:
        pass
    return True


def probe_media_sync(ffprobe_bin: str | None, file_path: Path) -> dict[str, Any]:
    if not ffprobe_bin:
        return {}
    try:
        out = subprocess.check_output(
            [
                ffprobe_bin,
                "-v", "quiet",
                "-print_format", "json",
                "-show_format",
                "-show_streams",
                str(file_path),
            ],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=15,
        )
        return json.loads(out)
    except Exception:
        return {}


def format_track_label(stream: dict[str, Any], idx: int, kind: str) -> str:
    tags = stream.get("tags") or {}
    raw_lang = str(tags.get("language") or "").strip().lower()
    lang_name = LANG_NAMES.get(raw_lang, raw_lang.upper() if raw_lang else "")
    title = str(tags.get("title") or "").strip()
    if kind == "audio":
        codec = str(stream.get("codec_name") or "").upper()
        ch = stream.get("channels")
        ch_txt = "5.1" if ch == 6 else ("Stereo" if ch == 2 else (f"{ch}ch" if ch else ""))
        base = title or lang_name or f"Audio {idx + 1}"
        if lang_name and title and lang_name.lower() not in title.lower():
            base = f"{lang_name} — {title}"
        meta = " ".join(p for p in (codec, ch_txt) if p)
        return f"{base} ({meta})" if meta else base
    base = title or lang_name or f"Subtitle {idx + 1}"
    if lang_name and title and lang_name.lower() not in title.lower():
        base = f"{lang_name} — {title}"
    return base


@dataclass
class CloudStreamState:
    stream_id: str
    room_code: str
    name: str
    duration: float | None
    storage_prefix: str
    media_token: str
    work_dir: Path
    source_path: Path | None = None
    audio_tracks: list[dict[str, Any]] = field(default_factory=list)
    active_audio: int = 0
    subtitle_tracks: list[dict[str, Any]] = field(default_factory=list)
    active_sub: int = 0
    subtitle_url: str | None = None
    resume_position: float | None = None
    process: asyncio.subprocess.Process | None = None
    tasks: list[asyncio.Task] = field(default_factory=list)
    ready: bool = False
    completed: bool = False
    published_segments: int = 0
    stopped: bool = False

    def playlist_url(self) -> str:
        return f"/media/{self.stream_id}/index.m3u8?token={self.media_token}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.stream_id,
            "name": self.name,
            "duration": self.duration,
            "url": self.playlist_url(),
            "subtitleUrl": self.subtitle_url,
            "audioTracks": self.audio_tracks,
            "activeAudio": self.active_audio,
            "subtitleTracks": self.subtitle_tracks,
            "activeSub": self.active_sub,
            "resumePosition": self.resume_position,
            "progressive": not self.completed,
        }


@dataclass
class UploadSession:
    upload_id: str
    room_code: str
    user_id: str
    actor_name: str
    filename: str
    expected_size: int
    part_path: Path
    created_at: float = field(default_factory=time.time)
    bytes_received: int = 0
    contiguous_end: int = 0
    received_ranges: list[tuple[int, int]] = field(default_factory=list)
    finished: bool = False
    cancelled: bool = False
    job_started: bool = False
    stream_id: str | None = None
    data_event: asyncio.Event = field(default_factory=asyncio.Event)
    pipeline_task: asyncio.Task | None = None


class ProgressivePipelineManager:
    def __init__(
        self,
        storage: MediaStorage,
        work_root: Path,
        ffmpeg_bin: str | None,
        ffprobe_bin: str | None,
        h264_encoder_args: list[str],
    ) -> None:
        self.storage = storage
        self.work_root = work_root
        self.uploads_dir = work_root / "uploads"
        self.streams_dir = work_root / "streams"
        self.uploads_dir.mkdir(parents=True, exist_ok=True)
        self.streams_dir.mkdir(parents=True, exist_ok=True)
        self.ffmpeg_bin = ffmpeg_bin
        self.ffprobe_bin = ffprobe_bin
        self.h264_encoder_args = h264_encoder_args
        self.max_upload_bytes = max(
            50 * 1024 * 1024,
            int(os.environ.get("MAX_UPLOAD_MB", "2048")) * 1024 * 1024,
        )
        self.uploads: dict[str, UploadSession] = {}

    def validate_upload_request(self, filename: str, file_size: int) -> tuple[str, str | None]:
        safe_name = sanitize_filename(filename)
        ext = Path(safe_name).suffix.lower()
        if ext not in ALLOWED_VIDEO_EXTS:
            return safe_name, f"Unsupported video format '{ext or 'unknown'}'. Use MP4, MKV, WebM, MOV, or AVI."
        if not isinstance(file_size, int) or file_size <= 0:
            return safe_name, "Invalid file size."
        if file_size > self.max_upload_bytes:
            mb = self.max_upload_bytes // (1024 * 1024)
            return safe_name, f"File exceeds the {mb} MB server upload limit."
        return safe_name, None

    def create_upload(self, room_code: str, user_id: str, actor_name: str, filename: str, file_size: int) -> UploadSession:
        safe_name, err = self.validate_upload_request(filename, file_size)
        if err:
            raise ValueError(err)
        uid = secrets.token_hex(8)
        ext = Path(safe_name).suffix.lower()
        part_path = self.uploads_dir / f"{uid}{ext}"
        sess = UploadSession(
            upload_id=uid,
            room_code=room_code,
            user_id=user_id,
            actor_name=actor_name,
            filename=safe_name,
            expected_size=file_size,
            part_path=part_path,
        )
        self.uploads[uid] = sess
        return sess

    def _merge_range(self, sess: UploadSession, start: int, end: int) -> None:
        sess.received_ranges.append((start, end))
        sess.received_ranges.sort()
        merged: list[tuple[int, int]] = []
        for s, e in sess.received_ranges:
            if not merged or s > merged[-1][1]:
                merged.append((s, e))
            else:
                merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        sess.received_ranges = merged
        if merged and merged[0][0] == 0:
            sess.contiguous_end = merged[0][1]

    async def write_chunk(self, upload_id: str, offset: int, data: bytes) -> UploadSession:
        sess = self.uploads.get(upload_id)
        if not sess or sess.cancelled:
            raise KeyError("Upload session not found.")
        if offset < 0 or offset + len(data) > self.max_upload_bytes:
            raise ValueError("Chunk exceeds upload limit.")

        def _write() -> None:
            mode = "r+b" if sess.part_path.exists() else "wb"
            with sess.part_path.open(mode) as fh:
                fh.seek(offset)
                fh.write(data)

        await asyncio.to_thread(_write)
        sess.bytes_received += len(data)
        self._merge_range(sess, offset, offset + len(data))
        sess.data_event.set()
        return sess

    def finish_upload(self, upload_id: str) -> UploadSession:
        sess = self.uploads.get(upload_id)
        if not sess:
            raise KeyError("Upload session not found.")
        sess.finished = True
        sess.data_event.set()
        return sess

    async def stop_stream(self, stream: CloudStreamState | None) -> None:
        if not stream:
            return
        stream.stopped = True
        for t in stream.tasks:
            if not t.done():
                t.cancel()
        if stream.process and stream.process.returncode is None:
            try:
                stream.process.terminate()
                await asyncio.wait_for(stream.process.wait(), timeout=2.5)
            except Exception:
                try:
                    stream.process.kill()
                except Exception:
                    pass
        try:
            await asyncio.to_thread(shutil.rmtree, stream.work_dir, True)
        except Exception:
            pass

    async def run_progressive_pipeline(
        self,
        sess: UploadSession,
        on_status: Callable[[dict[str, Any]], Awaitable[None]],
        on_ready: Callable[[CloudStreamState], Awaitable[None]],
        on_subtitles: Callable[[CloudStreamState], Awaitable[None]],
        on_error: Callable[[str], Awaitable[None]],
        resume_lookup: Callable[[str, str], float | None] | None = None,
    ) -> CloudStreamState | None:
        if not self.ffmpeg_bin:
            await on_error("ffmpeg is not installed on the cloud backend.")
            return None

        sess.job_started = True
        stream_id = secrets.token_hex(6)
        sess.stream_id = stream_id
        work_dir = self.streams_dir / stream_id
        work_dir.mkdir(parents=True, exist_ok=True)
        token = self.storage.sign_stream_token(stream_id)
        storage_prefix = f"streams/{stream_id}"

        await on_status({
            "type": "host_stream_status",
            "status": "preparing",
            "fileName": sess.filename,
        })

        # Wait until enough contiguous header bytes arrive (4 MB) or upload completes
        while not sess.cancelled and not sess.finished and sess.contiguous_end < min(sess.expected_size, 4 * 1024 * 1024):
            sess.data_event.clear()
            await asyncio.wait_for(sess.data_event.wait(), timeout=120)

        if sess.cancelled:
            return None

        # If trailing-moov MP4/MOV, wait cleanly for upload completion before probing/FFmpeg
        if not sess.finished and is_mp4_trailing_moov(sess.part_path):
            await on_status({
                "type": "host_stream_status",
                "status": "waiting_moov",
                "fileName": sess.filename,
            })
            while not sess.cancelled and not sess.finished:
                sess.data_event.clear()
                await asyncio.wait_for(sess.data_event.wait(), timeout=300)

        if sess.cancelled:
            return None

        return await self._start_ffmpeg_job(
            stream_id=stream_id,
            room_code=sess.room_code,
            display_name=sess.filename,
            source_path=sess.part_path,
            upload_sess=sess if not sess.finished else None,
            audio_idx=0,
            seek_start=0.0,
            media_token=token,
            storage_prefix=storage_prefix,
            work_dir=work_dir,
            on_ready=on_ready,
            on_subtitles=on_subtitles,
            on_error=on_error,
            resume_lookup=resume_lookup,
        )

    async def start_from_existing_file(
        self,
        room_code: str,
        display_name: str,
        source_path: Path,
        audio_idx: int = 0,
        seek_start: float = 0.0,
        on_ready: Callable[[CloudStreamState], Awaitable[None]] | None = None,
        on_subtitles: Callable[[CloudStreamState], Awaitable[None]] | None = None,
        on_error: Callable[[str], Awaitable[None]] | None = None,
        resume_lookup: Callable[[str, str], float | None] | None = None,
    ) -> CloudStreamState | None:
        stream_id = secrets.token_hex(6)
        work_dir = self.streams_dir / stream_id
        work_dir.mkdir(parents=True, exist_ok=True)
        token = self.storage.sign_stream_token(stream_id)
        return await self._start_ffmpeg_job(
            stream_id=stream_id,
            room_code=room_code,
            display_name=display_name,
            source_path=source_path,
            upload_sess=None,
            audio_idx=audio_idx,
            seek_start=seek_start,
            media_token=token,
            storage_prefix=f"streams/{stream_id}",
            work_dir=work_dir,
            on_ready=on_ready,
            on_subtitles=on_subtitles,
            on_error=on_error,
            resume_lookup=resume_lookup,
        )

    async def _start_ffmpeg_job(
        self,
        stream_id: str,
        room_code: str,
        display_name: str,
        source_path: Path,
        upload_sess: UploadSession | None,
        audio_idx: int,
        seek_start: float,
        media_token: str,
        storage_prefix: str,
        work_dir: Path,
        on_ready: Callable[[CloudStreamState], Awaitable[None]] | None,
        on_subtitles: Callable[[CloudStreamState], Awaitable[None]] | None,
        on_error: Callable[[str], Awaitable[None]] | None,
        resume_lookup: Callable[[str, str], float | None] | None,
    ) -> CloudStreamState | None:
        assert self.ffmpeg_bin is not None
        probe = await asyncio.to_thread(probe_media_sync, self.ffprobe_bin, source_path)
        streams = probe.get("streams", [])
        fmt = probe.get("format", {})

        # Fallback: if header-only probe was empty during partial upload, wait until finished
        if not streams and upload_sess and not upload_sess.finished:
            while not upload_sess.cancelled and not upload_sess.finished:
                upload_sess.data_event.clear()
                await asyncio.wait_for(upload_sess.data_event.wait(), timeout=300)
            if upload_sess.cancelled:
                return None
            probe = await asyncio.to_thread(probe_media_sync, self.ffprobe_bin, source_path)
            streams = probe.get("streams", [])
            fmt = probe.get("format", {})
            upload_sess = None

        duration: float | None = None
        try:
            if fmt.get("duration"):
                duration = float(fmt["duration"])
        except (ValueError, TypeError):
            pass

        v_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
        a_streams = [s for s in streams if s.get("codec_type") == "audio"]
        audio_idx = max(0, min(audio_idx, len(a_streams) - 1)) if a_streams else 0
        a_stream = a_streams[audio_idx] if a_streams else None

        s_streams = [
            s for s in streams
            if s.get("codec_type") == "subtitle"
            and s.get("codec_name") in ("subrip", "srt", "ass", "ssa", "webvtt", "mov_text")
        ]

        audio_tracks = [
            {
                "index": i,
                "label": format_track_label(s, i, "audio"),
                "lang": str((s.get("tags") or {}).get("language") or ""),
            }
            for i, s in enumerate(a_streams)
        ]

        raw_bitrate = 0
        try:
            raw_bitrate = int((v_stream or {}).get("bit_rate") or fmt.get("bit_rate") or 0)
        except (ValueError, TypeError):
            raw_bitrate = 0

        can_copy_video = (
            seek_start <= 0.5
            and v_stream is not None
            and v_stream.get("codec_name") == "h264"
            and v_stream.get("pix_fmt") in ("yuv420p", "yuvj420p")
            and 0 < raw_bitrate <= 2_200_000
        )

        video_args = (
            ["-c:v", "copy"]
            if can_copy_video
            else [
                "-vf", "scale='min(1280,iw)':-2,format=yuv420p",
                *self.h264_encoder_args,
                "-maxrate", "1450k",
                "-bufsize", "2900k",
                "-g", "96",
                "-keyint_min", "96",
            ]
        )

        audio_args = (
            ["-af", "aresample=async=1:first_pts=0", "-c:a", "aac", "-b:a", "112k", "-ar", "48000", "-ac", "2"]
            if a_stream is not None
            else ["-an"]
        )

        use_pipe = upload_sess is not None and not upload_sess.finished and seek_start <= 0.5
        m3u8_path = work_dir / "index.m3u8"
        seg_pattern = str(work_dir / "seg_%05d.ts")

        cmd = [
            self.ffmpeg_bin,
            "-y",
            "-hide_banner",
            "-loglevel", "warning",
            "-probesize", "5000000",
            "-analyzeduration", "5000000",
            "-fflags", "+genpts",
            "-avoid_negative_ts", "make_zero",
            *(["-ss", f"{seek_start:.2f}"] if (not use_pipe and seek_start > 0.5) else []),
            "-i", "pipe:0" if use_pipe else str(source_path),
            "-map", "0:v:0",
            *(["-map", f"0:a:{audio_idx}"] if a_stream is not None else []),
            *video_args,
            *audio_args,
            "-muxdelay", "0",
            "-muxpreload", "0",
            "-f", "hls",
            "-hls_time", "4",
            "-hls_list_size", "0",
            "-hls_playlist_type", "event",
            "-hls_flags", "independent_segments+temp_file",
            "-hls_segment_filename", seg_pattern,
            str(m3u8_path),
        ]

        log_fh = open(work_dir / "ffmpeg.log", "wb")
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE if use_pipe else asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=log_fh,
            )
        finally:
            log_fh.close()

        remaining_duration = (
            max(1.0, duration - seek_start) if duration is not None and seek_start > 0.5 else duration
        )
        resume_pos = resume_lookup(room_code, display_name) if (resume_lookup and seek_start <= 0.5) else None

        stream = CloudStreamState(
            stream_id=stream_id,
            room_code=room_code,
            name=display_name,
            duration=remaining_duration,
            storage_prefix=storage_prefix,
            media_token=media_token,
            work_dir=work_dir,
            source_path=source_path,
            audio_tracks=audio_tracks,
            active_audio=audio_idx,
            resume_position=resume_pos,
            process=proc,
        )

        if use_pipe and upload_sess is not None:
            feeder_task = asyncio.create_task(self._feed_pipe(proc, upload_sess, stream))
            stream.tasks.append(feeder_task)

        pub_task = asyncio.create_task(
            self._progressive_publish_loop(stream, m3u8_path, upload_sess, s_streams, on_ready, on_subtitles, on_error)
        )
        stream.tasks.append(pub_task)
        return stream

    async def _feed_pipe(
        self,
        proc: asyncio.subprocess.Process,
        sess: UploadSession,
        stream: CloudStreamState,
    ) -> None:
        assert proc.stdin is not None
        read_pos = 0
        try:
            while not stream.stopped and not sess.cancelled:
                avail = sess.contiguous_end
                if avail > read_pos:
                    def _read_slice() -> bytes:
                        with sess.part_path.open("rb") as fh:
                            fh.seek(read_pos)
                            return fh.read(min(1024 * 1024, avail - read_pos))

                    chunk = await asyncio.to_thread(_read_slice)
                    if chunk:
                        proc.stdin.write(chunk)
                        await proc.stdin.drain()
                        read_pos += len(chunk)
                        continue
                if sess.finished and read_pos >= sess.contiguous_end:
                    break
                sess.data_event.clear()
                if sess.contiguous_end > read_pos or sess.finished:
                    continue
                await asyncio.sleep(0.04)
        except (BrokenPipeError, ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            try:
                proc.stdin.close()
            except Exception:
                pass

    async def _progressive_publish_loop(
        self,
        stream: CloudStreamState,
        m3u8_path: Path,
        upload_sess: UploadSession | None,
        s_streams: list[dict[str, Any]],
        on_ready: Callable[[CloudStreamState], Awaitable[None]] | None,
        on_subtitles: Callable[[CloudStreamState], Awaitable[None]] | None,
        on_error: Callable[[str], Awaitable[None]] | None,
    ) -> None:
        uploaded_segs: set[str] = set()
        last_playlist_hash = ""
        ready_fired = False
        sub_task_started = False

        try:
            while not stream.stopped:
                proc_done = stream.process.returncode is not None if stream.process else True
                if not proc_done and stream.process:
                    # Non-blocking poll
                    try:
                        await asyncio.wait_for(stream.process.wait(), timeout=0.01)
                        proc_done = True
                    except asyncio.TimeoutError:
                        proc_done = False

                if m3u8_path.is_file():
                    try:
                        raw_txt = (await asyncio.to_thread(_read_bytes_retry, m3u8_path)).decode("utf-8", errors="replace")
                    except PermissionError:
                        raw_txt = ""

                    if raw_txt:
                        lines = raw_txt.splitlines()
                        out_lines: list[str] = []
                        seg_names: list[str] = []
                        for ln in lines:
                            s = ln.strip()
                            if s and not s.startswith("#") and s.endswith(".ts"):
                                seg_names.append(s)
                                out_lines.append(f"{s}?token={stream.media_token}")
                            else:
                                out_lines.append(ln)

                        for seg in seg_names:
                            if seg in uploaded_segs:
                                continue
                            seg_file = stream.work_dir / seg
                            if not seg_file.is_file() or seg_file.stat().st_size == 0:
                                continue
                            await self.storage.put_file(
                                f"{stream.storage_prefix}/{seg}",
                                seg_file,
                                content_type="video/mp2t",
                                cache_control="public, max-age=86400",
                            )
                            uploaded_segs.add(seg)
                            stream.published_segments = len(uploaded_segs)
                            if self.storage.is_cloud_object_store:
                                seg_file.unlink(missing_ok=True)

                        # Publish updated index.m3u8 containing only segments already uploaded!
                        safe_out: list[str] = []
                        pending_inf: str | None = None
                        for ln in out_lines:
                            s = ln.strip()
                            if s.startswith("#EXTINF:"):
                                pending_inf = ln
                            elif s and not s.startswith("#") and ".ts" in s:
                                seg_only = s.split("?", 1)[0]
                                if seg_only in uploaded_segs:
                                    if pending_inf is not None:
                                        safe_out.append(pending_inf)
                                    safe_out.append(ln)
                                pending_inf = None
                            else:
                                if pending_inf is not None:
                                    safe_out.append(pending_inf)
                                    pending_inf = None
                                safe_out.append(ln)

                        playlist_text = "\n".join(safe_out) + "\n"
                        if playlist_text != last_playlist_hash and uploaded_segs:
                            last_playlist_hash = playlist_text
                            await self.storage.put_bytes(
                                f"{stream.storage_prefix}/index.m3u8",
                                playlist_text.encode("utf-8"),
                                content_type="application/vnd.apple.mpegurl; charset=utf-8",
                                cache_control="no-store",
                            )

                        if not ready_fired and (len(uploaded_segs) >= 2 or (proc_done and len(uploaded_segs) >= 1)):
                            ready_fired = True
                            stream.ready = True
                            if on_ready:
                                await on_ready(stream)

                # Trigger subtitle extraction once source upload is complete
                if not sub_task_started and s_streams and stream.source_path and (upload_sess is None or upload_sess.finished):
                    sub_task_started = True
                    asyncio.create_task(self._extract_subtitles(stream, s_streams, on_subtitles))

                if proc_done:
                    rc = stream.process.returncode if stream.process else 0
                    if rc != 0 and not ready_fired:
                        err_log = ""
                        lf = stream.work_dir / "ffmpeg.log"
                        if lf.is_file():
                            err_log = lf.read_text(errors="replace")[-400:]
                        if on_error:
                            await on_error(f"FFmpeg could not process video: {err_log or 'unknown error'}")
                    elif ready_fired:
                        stream.completed = True
                    break

                await asyncio.sleep(0.35)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log.exception("Progressive publish error")
            if not ready_fired and on_error:
                await on_error(str(exc))

    async def _extract_subtitles(
        self,
        stream: CloudStreamState,
        s_streams: list[dict[str, Any]],
        on_subtitles: Callable[[CloudStreamState], Awaitable[None]] | None,
    ) -> None:
        if not self.ffmpeg_bin or not stream.source_path or not stream.source_path.is_file():
            return
        extracted: list[dict[str, Any]] = []
        for idx, s in enumerate(s_streams[:8]):
            out_vtt = stream.work_dir / f"sub_{idx}.vtt"
            try:
                p = await asyncio.create_subprocess_exec(
                    self.ffmpeg_bin, "-y", "-hide_banner", "-loglevel", "error",
                    "-i", str(stream.source_path),
                    "-map", f"0:{s['index']}",
                    "-f", "webvtt",
                    str(out_vtt),
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                await asyncio.wait_for(p.wait(), timeout=90)
                if out_vtt.is_file() and out_vtt.stat().st_size > 16:
                    await self.storage.put_file(
                        f"{stream.storage_prefix}/sub_{idx}.vtt",
                        out_vtt,
                        content_type="text/vtt; charset=utf-8",
                        cache_control="public, max-age=86400",
                    )
                    extracted.append({
                        "index": len(extracted),
                        "label": format_track_label(s, idx, "sub"),
                        "url": f"/media/{stream.stream_id}/sub_{idx}.vtt?token={stream.media_token}",
                    })
            except Exception:
                continue
        if extracted and not stream.stopped:
            stream.subtitle_tracks = extracted
            stream.active_sub = 0
            stream.subtitle_url = extracted[0]["url"]
            if on_subtitles:
                await on_subtitles(stream)
