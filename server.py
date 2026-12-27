"""
TwoGether Cinema Cloud — Always-On Watch-Party & Progressive HLS Server
Runs 24/7 in the cloud with aiohttp (HTTP + WebSockets on a single port),
chunked HTTP uploads, progressive FFmpeg HLS transcoding, Cloudflare R2 / S3
object storage (with local persistent disk fallback), HMAC-signed media URLs,
and full real-time sync, chat, social accounts, room locks, and WebRTC signaling.
"""

from __future__ import annotations

import asyncio
import http.cookiejar
import io
import ipaddress
import json
import logging
import mimetypes
import os
import re
import secrets
import shutil
import socket
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlencode, urlparse

from aiohttp import WSMsgType, web

import social_store
from media_pipeline import (
    CloudStreamState,
    ProgressivePipelineManager,
    UploadSession,
    detect_h264_encoder,
    find_binary,
)
from storage import MediaStorage

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("twogether.server")

SERVER_INSTANCE_ID = secrets.token_hex(8)
BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
EXT_DIR = BASE_DIR / "extension"


def _resolve_data_dir() -> Path:
    env_dir = os.environ.get("DATA_DIR", "").strip()
    if env_dir:
        p = Path(env_dir)
        p.mkdir(parents=True, exist_ok=True)
        return p
    if os.name == "nt":
        p = Path(os.environ.get("LOCALAPPDATA", str(Path.home()))) / "TwoGetherCinemaCloud"
    else:
        docker_data = Path("/data")
        if docker_data.is_dir() and os.access(docker_data, os.W_OK):
            p = docker_data
        else:
            p = BASE_DIR / "data"
    try:
        p.mkdir(parents=True, exist_ok=True)
        return p
    except OSError:
        p = Path(tempfile.gettempdir()) / "twogether_cloud_data"
        p.mkdir(parents=True, exist_ok=True)
        return p


DATA_DIR = _resolve_data_dir()
if not os.environ.get("TWOGETHER_DB_PATH"):
    os.environ["TWOGETHER_DB_PATH"] = str(DATA_DIR / "twogether.db")

WORK_ROOT = Path(os.environ.get("WORK_DIR", str(Path(tempfile.gettempdir()) / "twogether_work")))
WORK_ROOT.mkdir(parents=True, exist_ok=True)

store = social_store.SocialStore()
storage = MediaStorage(DATA_DIR / "media")

FFMPEG_BIN = find_binary("ffmpeg", BASE_DIR)
FFPROBE_BIN = find_binary("ffprobe", BASE_DIR)
H264_ENCODER_ARGS = detect_h264_encoder(FFMPEG_BIN)
pipeline = ProgressivePipelineManager(
    storage=storage,
    work_root=WORK_ROOT,
    ffmpeg_bin=FFMPEG_BIN,
    ffprobe_bin=FFPROBE_BIN,
    h264_encoder_args=H264_ENCODER_ARGS,
)

GOOGLE_CLIENT_ID = os.environ.get("GOOGLE_CLIENT_ID", "").strip()
GOOGLE_CLIENT_SECRET = os.environ.get("GOOGLE_CLIENT_SECRET", "").strip()
FRONTEND_URL = os.environ.get("FRONTEND_URL", "").strip().rstrip("/")
CORS_ALLOWED_ORIGINS = [
    o.strip().rstrip("/")
    for o in os.environ.get("CORS_ALLOWED_ORIGINS", "*").split(",")
    if o.strip()
]

ROOM_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
MAX_CHAT_HISTORY = 60
CHUNK_READ_LIMIT = 16 * 1024 * 1024
SAFE_MEDIA_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")

online_users: dict[str, set[web.WebSocketResponse]] = {}
pending_google_tickets: dict[str, dict[str, str]] = {}

RESUME_FILE = DATA_DIR / "twogether_resume.json"
_resume_store: dict[str, dict[str, Any]] | None = None


def now_ms() -> int:
    return int(time.time() * 1000)


def generate_room_code(length: int = 6) -> str:
    return "".join(secrets.choice(ROOM_ALPHABET) for _ in range(length))


def normalize_room_code(code: str) -> str:
    cleaned = "".join(ch for ch in code.upper() if ch.isalnum())
    return cleaned[:16]


def is_cloud_hosted() -> bool:
    if any(os.environ.get(v) for v in ("RENDER", "RAILWAY_ENVIRONMENT", "FLY_APP_NAME", "DYNO", "SPACE_ID", "TWOGETHER_CLOUD")):
        return True
    return True


def _load_resume_store() -> dict[str, dict[str, Any]]:
    global _resume_store
    if _resume_store is not None:
        return _resume_store
    try:
        if RESUME_FILE.is_file():
            data = json.loads(RESUME_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                _resume_store = data
                return _resume_store
    except Exception:
        pass
    _resume_store = {}
    return _resume_store


def save_resume_position(room_code: str, media_name: str | None, position: float, duration: float | None = None) -> None:
    if not room_code or not media_name:
        return
    rstore = _load_resume_store()
    key = f"{room_code}::{media_name}"
    if position < 15.0 or (duration and duration > 60 and position > duration - 25.0):
        if key in rstore:
            rstore.pop(key, None)
        else:
            return
    else:
        rstore[key] = {"position": round(position, 2), "updatedAt": now_ms()}
        if len(rstore) > 300:
            oldest = sorted(rstore.items(), key=lambda kv: kv[1].get("updatedAt", 0))[:60]
            for k, _ in oldest:
                rstore.pop(k, None)
    try:
        RESUME_FILE.write_text(json.dumps(rstore), encoding="utf-8")
    except Exception:
        pass


def get_resume_position(room_code: str, media_name: str | None) -> float | None:
    if not room_code or not media_name:
        return None
    rstore = _load_resume_store()
    entry = rstore.get(f"{room_code}::{media_name}")
    if isinstance(entry, dict) and isinstance(entry.get("position"), (int, float)):
        return float(entry["position"])
    return None


@dataclass
class Client:
    client_id: str
    name: str
    ws: web.WebSocketResponse
    user_id: str | None = None
    username: str | None = None
    joined_at: int = field(default_factory=now_ms)
    media_name: str | None = None
    media_duration: float | None = None
    media_size: int | None = None
    cam_on: bool = False
    mic_on: bool = False

    def to_public(self) -> dict[str, Any]:
        return {
            "id": self.client_id,
            "userId": self.user_id,
            "username": self.username,
            "name": self.name,
            "joinedAt": self.joined_at,
            "mediaName": self.media_name,
            "mediaDuration": self.media_duration,
            "mediaSize": self.media_size,
            "camOn": self.cam_on,
            "micOn": self.mic_on,
        }


@dataclass
class PlaybackState:
    is_playing: bool = False
    position: float = 0.0
    playback_rate: float = 1.0
    updated_at: int = field(default_factory=now_ms)
    updated_by: str | None = None

    def current_position(self, at_ms: int | None = None) -> float:
        if not self.is_playing:
            return max(0.0, self.position)
        ts = at_ms if at_ms is not None else now_ms()
        elapsed = max(0.0, (ts - self.updated_at) / 1000.0)
        return max(0.0, self.position + elapsed * self.playback_rate)

    def to_dict(self) -> dict[str, Any]:
        return {
            "isPlaying": self.is_playing,
            "position": self.position,
            "playbackRate": self.playback_rate,
            "updatedAt": self.updated_at,
            "updatedBy": self.updated_by,
        }


@dataclass
class Room:
    code: str
    host_id: str | None = None
    clients: dict[str, Client] = field(default_factory=dict)
    playback: PlaybackState = field(default_factory=PlaybackState)
    chat_history: list[dict[str, Any]] = field(default_factory=list)
    host_stream: CloudStreamState | None = None
    shared_url: dict[str, Any] | None = None
    active_upload_id: str | None = None
    created_at: int = field(default_factory=now_ms)


rooms: dict[str, Room] = {}


async def safe_send(ws: web.WebSocketResponse, payload: dict[str, Any]) -> bool:
    if ws.closed:
        return False
    try:
        await ws.send_str(json.dumps(payload))
        return True
    except Exception:
        return False


async def safe_send_raw(ws: web.WebSocketResponse, text: str) -> None:
    if ws.closed:
        return
    try:
        await ws.send_str(text)
    except Exception:
        pass


async def broadcast_room(
    room: Room,
    payload: dict[str, Any],
    exclude_id: str | None = None,
) -> None:
    targets = [
        client.ws
        for cid, client in list(room.clients.items())
        if cid != exclude_id and not client.ws.closed
    ]
    if not targets:
        return
    message = json.dumps(payload)
    await asyncio.gather(*(safe_send_raw(ws, message) for ws in targets), return_exceptions=True)


async def stop_room_stream(room: Room, delete_source: bool = False) -> None:
    hs = room.host_stream
    room.host_stream = None
    if hs is not None:
        src = hs.source_path
        await pipeline.stop_stream(hs)
        if delete_source and src:
            try:
                src.unlink(missing_ok=True)
            except Exception:
                pass


def _active_room_for_user(user_id: str) -> tuple[Room | None, Client | None]:
    for rm in rooms.values():
        for cl in rm.clients.values():
            if cl.user_id == user_id:
                return rm, cl
    return None, None


def _room_media_label(room: Room) -> str | None:
    if room.host_stream:
        return room.host_stream.name
    if room.shared_url:
        return str(room.shared_url.get("title") or room.shared_url.get("platform") or "Streaming")
    for cl in room.clients.values():
        if cl.media_name:
            return cl.media_name
    return None


def build_social_snapshot(user_id: str) -> dict[str, Any]:
    friends, incoming, outgoing = store.get_friends_and_requests(user_id)
    enriched_friends = []
    for f in friends:
        fid = f["id"]
        rm, _ = _active_room_for_user(fid)
        is_online = bool(online_users.get(fid))
        active_code = rm.code if rm else None
        active_media = _room_media_label(rm) if rm else None
        can_join = False
        access_mode = None
        if active_code:
            allowed, _, rmeta = store.can_user_join_room(active_code, user_id)
            can_join = allowed
            access_mode = rmeta["accessMode"] if rmeta else "friends"
        enriched_friends.append({
            **f,
            "online": is_online,
            "activeRoomCode": active_code,
            "activeRoomMedia": active_media,
            "roomAccessMode": access_mode,
            "canJoin": can_join,
        })

    saved_rooms = store.list_user_rooms(user_id)
    for rmeta in saved_rooms:
        live = rooms.get(rmeta["roomCode"])
        rmeta["liveCount"] = len(live.clients) if live else 0
        rmeta["activeMedia"] = _room_media_label(live) if live else None
        rmeta["isOwner"] = rmeta["ownerId"] == user_id

    return {
        "friends": enriched_friends,
        "incomingRequests": incoming,
        "outgoingRequests": outgoing,
        "rooms": saved_rooms,
        "googleEnabled": bool(GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET),
    }


async def push_social_to_users(user_ids: list[str] | set[str]) -> None:
    for uid in set(user_ids):
        conns = list(online_users.get(uid, ()))
        if not conns:
            continue
        user = store.get_user_by_id(uid)
        if not user:
            continue
        payload = json.dumps({"type": "social_state", "user": user, **build_social_snapshot(uid)})
        await asyncio.gather(*(safe_send_raw(c, payload) for c in conns), return_exceptions=True)


async def notify_friends_of(user_id: str) -> None:
    friends, _, _ = store.get_friends_and_requests(user_id)
    targets = [f["id"] for f in friends] + [user_id]
    await push_social_to_users(targets)


def room_snapshot(room: Room, you: Client) -> dict[str, Any]:
    settings = store.get_room_settings(room.code)
    return {
        "type": "room_state",
        "roomCode": room.code,
        "youId": you.client_id,
        "hostId": room.host_id,
        "roomSettings": settings,
        "ffmpegAvailable": bool(FFMPEG_BIN),
        "cloudHosted": is_cloud_hosted(),
        "storageBackend": storage.backend_name,
        "maxUploadBytes": pipeline.max_upload_bytes,
        "serverTime": now_ms(),
        "playback": room.playback.to_dict(),
        "peers": [c.to_public() for c in room.clients.values()],
        "chatHistory": room.chat_history,
        "hostStream": room.host_stream.to_dict() if room.host_stream and room.host_stream.ready else None,
        "sharedUrl": room.shared_url,
    }


async def remove_client(room: Room, client: Client) -> None:
    if client.client_id not in room.clients:
        return
    del room.clients[client.client_id]
    if not room.clients:
        if room.active_upload_id and room.active_upload_id in pipeline.uploads:
            old_sess = pipeline.uploads[room.active_upload_id]
            old_sess.cancelled = True
            old_sess.data_event.set()
            if old_sess.pipeline_task and not old_sess.pipeline_task.done():
                old_sess.pipeline_task.cancel()
            try:
                old_sess.part_path.unlink(missing_ok=True)
            except Exception:
                pass
            pipeline.uploads.pop(room.active_upload_id, None)
        await stop_room_stream(room, delete_source=True)
        rooms.pop(room.code, None)
        return
    if room.host_id == client.client_id:
        room.host_id = next(iter(room.clients.keys()), None)
    await broadcast_room(
        room,
        {
            "type": "peer_left",
            "peerId": client.client_id,
            "peerName": client.name,
            "peers": [c.to_public() for c in room.clients.values()],
            "hostId": room.host_id,
            "serverTime": now_ms(),
        },
    )


async def _run_room_upload_pipeline(room: Room, sess: UploadSession) -> None:
    """Run progressive FFmpeg HLS transcode & cloud upload as upload chunks arrive."""
    async def on_status(payload: dict[str, Any]) -> None:
        if room.code in rooms:
            await broadcast_room(room, payload)

    async def on_ready(stream: CloudStreamState) -> None:
        if room.code not in rooms or sess.cancelled:
            await pipeline.stop_stream(stream)
            return
        if room.host_stream and room.host_stream.stream_id != stream.stream_id:
            await stop_room_stream(room, delete_source=False)
        room.host_stream = stream
        room.shared_url = None
        ts = now_ms()
        room.playback = PlaybackState(
            is_playing=False,
            position=0.0,
            playback_rate=1.0,
            updated_at=ts,
            updated_by=room.host_id,
        )
        await broadcast_room(
            room,
            {
                "type": "host_stream",
                "stream": stream.to_dict(),
                "playback": room.playback.to_dict(),
                "actorName": sess.actor_name,
            },
        )

    async def on_subtitles(stream: CloudStreamState) -> None:
        if room.code in rooms and room.host_stream and room.host_stream.stream_id == stream.stream_id:
            await broadcast_room(
                room,
                {
                    "type": "host_subtitle",
                    "streamId": stream.stream_id,
                    "subtitleUrl": stream.subtitle_url,
                    "subtitleTracks": stream.subtitle_tracks,
                    "activeSub": stream.active_sub,
                },
            )

    async def on_error(msg: str) -> None:
        if room.code in rooms:
            await broadcast_room(room, {"type": "host_stream_error", "message": msg})

    try:
        stream = await pipeline.run_progressive_pipeline(
            sess=sess,
            on_status=on_status,
            on_ready=on_ready,
            on_subtitles=on_subtitles,
            on_error=on_error,
            resume_lookup=get_resume_position,
        )
        if stream and not sess.cancelled and room.code in rooms:
            room.host_stream = stream
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.exception("Cloud upload pipeline failed")
        await on_error(str(exc))


# ---------------- CORS & HTTP Helpers ----------------

def _cors_origin(request: web.Request) -> str | None:
    origin = request.headers.get("Origin")
    if not origin:
        return "*" if "*" in CORS_ALLOWED_ORIGINS else None
    if "*" in CORS_ALLOWED_ORIGINS:
        return origin
    clean = origin.rstrip("/")
    if clean in CORS_ALLOWED_ORIGINS:
        return origin
    return None


@web.middleware
async def cors_middleware(request: web.Request, handler: Any) -> web.StreamResponse:
    allowed = _cors_origin(request)
    if request.method == "OPTIONS":
        resp = web.Response(status=204)
        if allowed:
            resp.headers["Access-Control-Allow-Origin"] = allowed
            resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
            resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Requested-With"
            resp.headers["Access-Control-Max-Age"] = "86400"
            if allowed != "*":
                resp.headers["Vary"] = "Origin"
        return resp

    try:
        resp = await handler(request)
    except web.HTTPException as exc:
        resp = exc
    if allowed and not isinstance(resp, web.WebSocketResponse):
        resp.headers.setdefault("Access-Control-Allow-Origin", allowed)
        if allowed != "*":
            resp.headers.setdefault("Vary", "Origin")
    return resp


def _bearer_user(request: web.Request) -> dict[str, Any] | None:
    auth_hdr = request.headers.get("Authorization", "")
    token = ""
    if auth_hdr.lower().startswith("bearer "):
        token = auth_hdr[7:].strip()
    elif "token" in request.query:
        token = str(request.query["token"]).strip()
    if not token:
        return None
    return store.verify_session(token)


async def serve_static_file_async(
    file_path: Path,
    cache_control: str = "no-store, must-revalidate",
) -> web.Response:
    if not file_path.is_file():
        return web.Response(status=404, text="Not Found")
    mime, _ = mimetypes.guess_type(str(file_path))
    ext = file_path.suffix.lower()
    if ext == ".js":
        mime = "application/javascript"
    elif ext == ".css":
        mime = "text/css"
    elif ext == ".html":
        mime = "text/html"
    elif ext == ".m3u8":
        mime = "application/vnd.apple.mpegurl"
    elif ext == ".ts":
        mime = "video/mp2t"
    elif ext == ".vtt":
        mime = "text/vtt"
    elif ext == ".webmanifest":
        mime = "application/manifest+json"
    elif not mime:
        mime = "application/octet-stream"

    data = await asyncio.to_thread(file_path.read_bytes)
    resp = web.Response(body=data, content_type=mime)
    resp.headers["Cache-Control"] = cache_control
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


def _normalize_remote_video_url(raw_url: str) -> str:
    u = raw_url.strip()
    m = re.search(r"drive\.google\.com/(?:file/d/|open\?id=|uc\?id=)([A-Za-z0-9_-]{10,})", u)
    if not m:
        qs = parse_qs(urlparse(u).query)
        file_id = qs["id"][0] if ("drive.google.com" in u and "id" in qs) else None
    else:
        file_id = m.group(1)
    if file_id:
        return f"https://drive.usercontent.google.com/download?id={file_id}&export=download&confirm=t"
    if "dropbox.com/" in u:
        if "dl=0" in u:
            return u.replace("dl=0", "dl=1")
        if "dl=1" not in u and "raw=1" not in u:
            sep = "&" if "?" in u else "?"
            return f"{u}{sep}dl=1"
    return u


def _is_safe_public_url(raw_url: str) -> bool:
    try:
        p = urlparse(raw_url)
        if p.scheme not in ("http", "https") or not p.hostname:
            return False
        infos = socket.getaddrinfo(p.hostname, p.port or (443 if p.scheme == "https" else 80))
        for info in infos:
            ip = ipaddress.ip_address(info[4][0])
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved:
                return False
        return True
    except Exception:
        return False


def _proxy_fetch_sync(target_url: str, range_hdr: str | None) -> tuple[int, dict[str, str], bytes]:
    resolved = _normalize_remote_video_url(target_url)
    if not _is_safe_public_url(resolved):
        return 403, {"Content-Type": "text/plain; charset=utf-8"}, b"Blocked URL"

    jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
    max_chunk = 1572864
    req_range = range_hdr
    if not req_range or not req_range.startswith("bytes="):
        req_range = f"bytes=0-{max_chunk - 1}"
    else:
        spec = req_range[len("bytes="):].split(",")[0].strip()
        s_str, _, e_str = spec.partition("-")
        if s_str.isdigit():
            start_b = int(s_str)
            end_b = int(e_str) if e_str.isdigit() else start_b + max_chunk - 1
            end_b = min(end_b, start_b + max_chunk - 1)
            req_range = f"bytes={start_b}-{end_b}"

    def _do_req(url_to_get: str, rng: str | None) -> urllib.response.addinfourl:
        hdrs = {"User-Agent": "Mozilla/5.0 TwoGetherCinemaCloud/1.0"}
        if rng:
            hdrs["Range"] = rng
        return opener.open(urllib.request.Request(url_to_get, headers=hdrs), timeout=20)

    try:
        resp = _do_req(resolved, req_range)
    except urllib.error.HTTPError as he:
        if he.code == 416 and req_range:
            resp = _do_req(resolved, None)
        else:
            return he.code, {"Content-Type": "text/plain; charset=utf-8"}, str(he).encode()

    ctype = (resp.headers.get("Content-Type") or "video/mp4").split(";")[0].strip().lower()
    if "text/html" in ctype and "drive.google" in target_url:
        html_txt = resp.read(256 * 1024).decode("utf-8", errors="replace")
        resp.close()
        fid_m = re.search(r'name="id"\s+value="([^"]+)"', html_txt)
        conf_m = re.search(r'name="confirm"\s+value="([^"]+)"', html_txt)
        uuid_m = re.search(r'name="uuid"\s+value="([^"]+)"', html_txt)
        if fid_m:
            params = {"id": fid_m.group(1), "export": "download", "confirm": conf_m.group(1) if conf_m else "t"}
            if uuid_m:
                params["uuid"] = uuid_m.group(1)
            retry_url = "https://drive.usercontent.google.com/download?" + urlencode(params)
            if not _is_safe_public_url(retry_url):
                return 403, {"Content-Type": "text/plain; charset=utf-8"}, b"Blocked"
            resp = _do_req(retry_url, req_range)
            ctype = (resp.headers.get("Content-Type") or "video/mp4").split(";")[0].strip().lower()

    data = resp.read(max_chunk + 65536)
    status = getattr(resp, "status", 200) or 200
    out_ctype = "video/mp4" if ctype in ("", "application/octet-stream", "binary/octet-stream") else ctype
    out_headers = {
        "Content-Type": out_ctype,
        "Accept-Ranges": "bytes",
        "Cache-Control": "no-store",
    }
    if resp.headers.get("Content-Range"):
        out_headers["Content-Range"] = resp.headers["Content-Range"]
    resp.close()
    return status, out_headers, data


# ---------------- HTTP Route Handlers ----------------

async def handle_health(request: web.Request) -> web.Response:
    return web.json_response({
        "status": "ok",
        "mode": "cloud",
        "storageBackend": storage.backend_name,
        "rooms": len(rooms),
        "ffmpeg": bool(FFMPEG_BIN),
        "maxUploadBytes": pipeline.max_upload_bytes,
        "encoder": H264_ENCODER_ARGS[1] if len(H264_ENCODER_ARGS) > 1 else None,
        "serverTime": now_ms(),
        "instanceId": SERVER_INSTANCE_ID,
    })


async def handle_index(request: web.Request) -> web.Response:
    return await serve_static_file_async(STATIC_DIR / "index.html")


async def handle_manifest(request: web.Request) -> web.Response:
    return await serve_static_file_async(STATIC_DIR / "manifest.webmanifest")


async def handle_sw(request: web.Request) -> web.Response:
    return await serve_static_file_async(STATIC_DIR / "sw.js", cache_control="no-cache")


async def handle_robots(request: web.Request) -> web.Response:
    host_hdr = request.headers.get("Host", "localhost:8000")
    proto = request.headers.get("X-Forwarded-Proto", "https" if "." in host_hdr else "http")
    txt = f"User-agent: *\nAllow: /\nSitemap: {proto}://{host_hdr}/sitemap.xml\n"
    return web.Response(text=txt, content_type="text/plain")


async def handle_sitemap(request: web.Request) -> web.Response:
    host_hdr = request.headers.get("Host", "localhost:8000")
    proto = request.headers.get("X-Forwarded-Proto", "https" if "." in host_hdr else "http")
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        f'  <url><loc>{proto}://{host_hdr}/</loc><changefreq>weekly</changefreq><priority>1.0</priority></url>\n'
        '</urlset>\n'
    )
    return web.Response(text=xml, content_type="application/xml")


async def handle_static(request: web.Request) -> web.Response:
    rel = request.match_info["tail"]
    candidate = (STATIC_DIR / rel).resolve()
    static_root = STATIC_DIR.resolve()
    if static_root not in candidate.parents and candidate != static_root:
        return web.Response(status=403, text="Forbidden")
    return await serve_static_file_async(candidate)


async def handle_google_start(request: web.Request) -> web.Response:
    if not (GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET):
        return web.Response(status=503, text="Google OAuth not configured")
    host_hdr = request.headers.get("Host", "localhost:8000")
    proto = request.headers.get("X-Forwarded-Proto", "https" if "." in host_hdr else "http")
    redirect_uri = f"{proto}://{host_hdr}/api/auth/google/callback"
    state_tok = secrets.token_urlsafe(16)
    pending_google_tickets[f"state:{state_tok}"] = {"redirect_uri": redirect_uri}
    params = urlencode({
        "client_id": GOOGLE_CLIENT_ID,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": "openid email profile",
        "state": state_tok,
        "prompt": "select_account",
    })
    raise web.HTTPFound(location=f"https://accounts.google.com/o/oauth2/v2/auth?{params}")


async def handle_google_callback(request: web.Request) -> web.Response:
    base_dest = FRONTEND_URL if FRONTEND_URL else ""
    code = request.query.get("code", "")
    state_tok = request.query.get("state", "")
    st_info = pending_google_tickets.pop(f"state:{state_tok}", None)
    if not code or not st_info:
        raise web.HTTPFound(location=f"{base_dest}/?authError=Google+login+cancelled")
    try:
        def _exchange() -> dict[str, Any]:
            tok_req = urllib.request.Request(
                "https://oauth2.googleapis.com/token",
                data=urlencode({
                    "code": code,
                    "client_id": GOOGLE_CLIENT_ID,
                    "client_secret": GOOGLE_CLIENT_SECRET,
                    "redirect_uri": st_info["redirect_uri"],
                    "grant_type": "authorization_code",
                }).encode("utf-8"),
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            tok_data = json.loads(urllib.request.urlopen(tok_req, timeout=15).read().decode("utf-8"))
            u_req = urllib.request.Request(
                "https://www.googleapis.com/oauth2/v3/userinfo",
                headers={"Authorization": f"Bearer {tok_data['access_token']}"},
            )
            return json.loads(urllib.request.urlopen(u_req, timeout=15).read().decode("utf-8"))

        profile = await asyncio.to_thread(_exchange)
        sub = str(profile["sub"])
        existing = store.find_google_user_by_sub(sub)
        if existing:
            sess = store.create_session(existing["id"])
            raise web.HTTPFound(location=f"{base_dest}/?authToken={sess}")
        ticket = secrets.token_urlsafe(20)
        pending_google_tickets[ticket] = {
            "sub": sub,
            "name": str(profile.get("name") or ""),
            "email": str(profile.get("email") or ""),
        }
        raise web.HTTPFound(location=f"{base_dest}/?googleTicket={ticket}")
    except web.HTTPFound:
        raise
    except Exception:
        raise web.HTTPFound(location=f"{base_dest}/?authError=Google+sign-in+failed")


async def handle_upload_init(request: web.Request) -> web.Response:
    user = _bearer_user(request)
    if not user:
        return web.json_response({"error": "Authentication required."}, status=401)
    if not FFMPEG_BIN:
        return web.json_response({"error": "ffmpeg is not installed on this server."}, status=503)

    try:
        body = await request.json()
    except Exception:
        return web.json_response({"error": "Invalid JSON body."}, status=400)

    room_code = normalize_room_code(str(body.get("roomCode") or ""))
    filename = str(body.get("fileName") or "video.mkv")
    try:
        file_size = int(body.get("fileSize") or 0)
    except (ValueError, TypeError):
        file_size = 0

    room = rooms.get(room_code)
    if not room:
        return web.json_response({"error": "Join a live room before uploading a movie."}, status=404)
    allowed, reason, _ = store.can_user_join_room(room_code, user["id"])
    if not allowed:
        return web.json_response({"error": reason or "Access denied for this room."}, status=403)

    # Cancel any prior upload in progress for this room so rapid retries stay clean
    if room.active_upload_id and room.active_upload_id in pipeline.uploads:
        prev = pipeline.uploads[room.active_upload_id]
        prev.cancelled = True
        prev.data_event.set()
        if prev.pipeline_task and not prev.pipeline_task.done():
            prev.pipeline_task.cancel()
    await stop_room_stream(room, delete_source=True)

    actor_name = user.get("displayName") or user.get("username") or "Host"
    try:
        sess = pipeline.create_upload(room_code, user["id"], actor_name, filename, file_size)
    except ValueError as exc:
        return web.json_response({"error": str(exc)}, status=400)

    room.active_upload_id = sess.upload_id
    sess.pipeline_task = asyncio.create_task(_run_room_upload_pipeline(room, sess))

    return web.json_response({
        "uploadId": sess.upload_id,
        "fileName": sess.filename,
        "maxUploadBytes": pipeline.max_upload_bytes,
        "chunkSizeBytes": 2 * 1024 * 1024,
        "storageBackend": storage.backend_name,
    })


async def handle_upload_chunk(request: web.Request) -> web.Response:
    user = _bearer_user(request)
    if not user:
        return web.json_response({"error": "Authentication required."}, status=401)

    upload_id = request.match_info["upload_id"]
    sess = pipeline.uploads.get(upload_id)
    if not sess or sess.cancelled:
        return web.json_response({"error": "Upload session not found or cancelled."}, status=404)
    if sess.user_id != user["id"]:
        return web.json_response({"error": "Forbidden."}, status=403)

    try:
        offset = int(request.query.get("offset", "0"))
    except ValueError:
        return web.json_response({"error": "Invalid chunk offset."}, status=400)

    data = await request.read()
    if not data:
        return web.json_response({"error": "Empty chunk."}, status=400)
    if len(data) > CHUNK_READ_LIMIT:
        return web.json_response({"error": "Chunk exceeds 16 MB per request."}, status=413)

    try:
        await pipeline.write_chunk(upload_id, offset, data)
    except ValueError as exc:
        return web.json_response({"error": str(exc)}, status=413)
    except KeyError:
        return web.json_response({"error": "Upload session ended."}, status=404)

    return web.json_response({
        "ok": True,
        "receivedBytes": sess.bytes_received,
        "contiguousEnd": sess.contiguous_end,
        "expectedSize": sess.expected_size,
    })


async def handle_upload_finish(request: web.Request) -> web.Response:
    user = _bearer_user(request)
    if not user:
        return web.json_response({"error": "Authentication required."}, status=401)
    upload_id = request.match_info["upload_id"]
    sess = pipeline.uploads.get(upload_id)
    if not sess:
        return web.json_response({"error": "Upload session not found."}, status=404)
    if sess.user_id != user["id"]:
        return web.json_response({"error": "Forbidden."}, status=403)
    pipeline.finish_upload(upload_id)
    return web.json_response({"ok": True, "uploadId": upload_id, "bytesReceived": sess.bytes_received})


async def handle_upload_cancel(request: web.Request) -> web.Response:
    user = _bearer_user(request)
    if not user:
        return web.json_response({"error": "Authentication required."}, status=401)
    upload_id = request.match_info["upload_id"]
    sess = pipeline.uploads.get(upload_id)
    if not sess:
        return web.json_response({"ok": True})
    if sess.user_id != user["id"]:
        return web.json_response({"error": "Forbidden."}, status=403)
    sess.cancelled = True
    sess.data_event.set()
    if sess.pipeline_task and not sess.pipeline_task.done():
        sess.pipeline_task.cancel()
    try:
        sess.part_path.unlink(missing_ok=True)
    except Exception:
        pass
    pipeline.uploads.pop(upload_id, None)
    return web.json_response({"ok": True})


async def handle_signed_media(request: web.Request) -> web.Response:
    stream_id = request.match_info["stream_id"]
    filename = request.match_info["filename"]
    token = request.query.get("token", "").strip()

    if not SAFE_MEDIA_NAME_RE.match(stream_id) or not SAFE_MEDIA_NAME_RE.match(filename) or ".." in filename:
        return web.Response(status=400, text="Invalid media path")

    if not storage.verify_stream_token(token, stream_id):
        return web.Response(status=403, text="Invalid or expired stream token")

    key = f"streams/{stream_id}/{filename}"
    ext = Path(filename).suffix.lower()

    # Keep index.m3u8 on origin so relative seg_XXXXX.ts?token=... URLs resolve cleanly and update live;
    # segments/subtitles may redirect directly to R2/S3 CDN edge when R2_PRESIGN_REDIRECT=1.
    if ext != ".m3u8" and storage.presign_redirect:
        presigned = await storage.presigned_get_url(key, expires_in=3600)
        if presigned:
            resp = web.HTTPFound(location=presigned)
            resp.headers["Cache-Control"] = "public, max-age=300"
            raise resp

    found = await storage.get_bytes(key)
    if found is None:
        return web.Response(status=404, text="Media segment not found")

    data, ctype = found
    cache_hdr = "no-store" if ext == ".m3u8" else "public, max-age=86400"
    # Strip charset before passing content_type to aiohttp.Response
    base_ctype = ctype.split(";")[0].strip()
    charset = "utf-8" if "charset=utf-8" in ctype or ext in (".m3u8", ".vtt") else None
    resp = web.Response(body=data, content_type=base_ctype, charset=charset)
    resp.headers["Cache-Control"] = cache_hdr
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


async def handle_proxy(request: web.Request) -> web.Response:
    raw_target = unquote(request.query.get("url", "")).strip()
    if not raw_target:
        return web.Response(status=400, text="Missing url parameter")
    try:
        st, hdrs, body = await asyncio.to_thread(_proxy_fetch_sync, raw_target, request.headers.get("Range"))
        ctype = hdrs.pop("Content-Type", "video/mp4")
        resp = web.Response(status=st, body=body, content_type=ctype.split(";")[0].strip())
        for k, v in hdrs.items():
            resp.headers[k] = v
        return resp
    except Exception as exc:
        return web.Response(status=502, text=f"Proxy error: {exc}")


async def handle_extension_zip(request: web.Request) -> web.Response:
    if not EXT_DIR.is_dir():
        return web.Response(status=404, text="Extension not found")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for item in sorted(EXT_DIR.rglob("*")):
            if item.is_file():
                zf.write(item, item.relative_to(EXT_DIR))
    resp = web.Response(body=buf.getvalue(), content_type="application/zip")
    resp.headers["Content-Disposition"] = 'attachment; filename="twogether-sync-extension.zip"'
    return resp


async def handle_converter_zip(request: web.Request) -> web.Response:
    bat = BASE_DIR / "Convert Movie for Browser.bat"
    ps1 = BASE_DIR / "convert_movie.ps1"
    if not bat.is_file() or not ps1.is_file():
        return web.Response(status=404, text="Converter not found")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(bat, bat.name)
        zf.write(ps1, ps1.name)
    resp = web.Response(body=buf.getvalue(), content_type="application/zip")
    resp.headers["Content-Disposition"] = 'attachment; filename="twogether-movie-converter.zip"'
    return resp


# ---------------- WebSocket Handler ----------------

async def handle_ws(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(max_msg_size=2 * 1024 * 1024, heartbeat=20.0)
    await ws.prepare(request)

    current_room: Room | None = None
    current_client: Client | None = None
    ws_user: dict[str, Any] | None = None

    def bind_ws_user(u: dict[str, Any] | None) -> None:
        nonlocal ws_user
        if ws_user and ws_user["id"] in online_users:
            online_users[ws_user["id"]].discard(ws)
            if not online_users[ws_user["id"]]:
                online_users.pop(ws_user["id"], None)
        ws_user = u
        if u:
            online_users.setdefault(u["id"], set()).add(ws)

    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue

            try:
                data = json.loads(msg.data)
            except json.JSONDecodeError:
                continue
            if not isinstance(data, dict):
                continue

            msg_type = data.get("type")
            log.debug("ws recv msg_type=%s", msg_type)

            if msg_type == "ping":
                await safe_send(ws, {"type": "pong", "t0": data.get("t0"), "serverTime": now_ms()})
                continue

            if msg_type == "auth_resume":
                token = str(data.get("token") or "").strip()
                user = store.verify_session(token)
                if not user:
                    await safe_send(ws, {
                        "type": "auth_required",
                        "googleEnabled": bool(GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET),
                    })
                    continue
                bind_ws_user(user)
                await safe_send(ws, {"type": "auth_ok", "token": token, "user": user, **build_social_snapshot(user["id"])})
                await notify_friends_of(user["id"])
                continue

            if msg_type == "auth_register":
                user, token, err = store.register_user(
                    str(data.get("username") or ""),
                    str(data.get("password") or ""),
                    str(data.get("displayName") or ""),
                )
                if err or not user or not token:
                    await safe_send(ws, {"type": "auth_error", "message": err or "Could not register."})
                    continue
                bind_ws_user(user)
                await safe_send(ws, {"type": "auth_ok", "token": token, "user": user, **build_social_snapshot(user["id"])})
                continue

            if msg_type == "auth_login":
                user, token, err = store.login_user(
                    str(data.get("username") or ""),
                    str(data.get("password") or ""),
                )
                if err or not user or not token:
                    await safe_send(ws, {"type": "auth_error", "message": err or "Invalid credentials."})
                    continue
                bind_ws_user(user)
                await safe_send(ws, {"type": "auth_ok", "token": token, "user": user, **build_social_snapshot(user["id"])})
                await notify_friends_of(user["id"])
                continue

            if msg_type == "auth_google_complete":
                ticket = str(data.get("ticket") or "").strip()
                info = pending_google_tickets.get(ticket)
                if not info:
                    await safe_send(ws, {"type": "auth_error", "message": "Google login expired. Please try again."})
                    continue
                user, token, err = store.upsert_google_user(
                    info["sub"],
                    str(data.get("username") or ""),
                    str(data.get("displayName") or info.get("name") or ""),
                )
                if err or not user or not token:
                    await safe_send(ws, {"type": "auth_error", "message": err or "Could not save username."})
                    continue
                pending_google_tickets.pop(ticket, None)
                bind_ws_user(user)
                await safe_send(ws, {"type": "auth_ok", "token": token, "user": user, **build_social_snapshot(user["id"])})
                await notify_friends_of(user["id"])
                continue

            if msg_type == "auth_logout":
                token = str(data.get("token") or "").strip()
                if token:
                    store.revoke_session(token)
                old_uid = ws_user["id"] if ws_user else None
                if current_room and current_client:
                    await remove_client(current_room, current_client)
                    current_room = None
                    current_client = None
                bind_ws_user(None)
                if old_uid:
                    await notify_friends_of(old_uid)
                await safe_send(ws, {"type": "auth_required", "googleEnabled": bool(GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET)})
                continue

            if msg_type == "profile_update":
                if not ws_user:
                    await safe_send(ws, {"type": "auth_required"})
                    continue
                updated, err = store.update_profile(
                    ws_user["id"],
                    display_name=data.get("displayName"),
                    new_password=data.get("newPassword"),
                )
                if err or not updated:
                    await safe_send(ws, {"type": "social_error", "message": err or "Update failed."})
                    continue
                ws_user = updated
                if current_client and current_room:
                    current_client.name = updated["displayName"]
                    await broadcast_room(current_room, {"type": "peers_updated", "peers": [c.to_public() for c in current_room.clients.values()]})
                await push_social_to_users([updated["id"]])
                await notify_friends_of(updated["id"])
                await safe_send(ws, {"type": "social_toast", "message": "Profile updated"})
                continue

            if msg_type == "friend_add":
                if not ws_user:
                    await safe_send(ws, {"type": "auth_required"})
                    continue
                status_kind, target, err = store.add_friend(ws_user["id"], str(data.get("username") or ""))
                if err or not target:
                    await safe_send(ws, {"type": "social_error", "message": err or "Could not add friend."})
                    continue
                await push_social_to_users([ws_user["id"], target["id"]])
                msg_txt = (
                    f"You and @{target['username']} are now friends!"
                    if status_kind == "accepted"
                    else f"Friend request sent to @{target['username']}"
                )
                await safe_send(ws, {"type": "social_toast", "message": msg_txt})
                continue

            if msg_type == "friend_respond":
                if not ws_user:
                    await safe_send(ws, {"type": "auth_required"})
                    continue
                req_id = str(data.get("userId") or "")
                ok, err = store.respond_friend(ws_user["id"], req_id, bool(data.get("accept")))
                if not ok:
                    await safe_send(ws, {"type": "social_error", "message": err or "Failed."})
                    continue
                await push_social_to_users([ws_user["id"], req_id])
                await safe_send(ws, {"type": "social_toast", "message": "Friend added ♥" if data.get("accept") else "Request declined"})
                continue

            if msg_type == "friend_remove":
                if not ws_user:
                    continue
                other_id = str(data.get("userId") or "")
                store.remove_friend(ws_user["id"], other_id)
                await push_social_to_users([ws_user["id"], other_id])
                continue

            if msg_type == "room_create":
                if not ws_user:
                    await safe_send(ws, {"type": "auth_required"})
                    continue
                raw_code = str(data.get("roomCode") or "").strip()
                code = normalize_room_code(raw_code) or generate_room_code()
                existing = store.get_room_settings(code)
                if existing and existing["ownerId"] != ws_user["id"]:
                    await safe_send(ws, {"type": "social_error", "message": f"Room {code} belongs to @{existing['ownerUsername']}. Pick another code."})
                    continue
                settings = store.ensure_or_claim_room(
                    code,
                    ws_user["id"],
                    access_mode=str(data.get("accessMode") or "friends"),
                    title=str(data.get("title") or ""),
                )
                await push_social_to_users([ws_user["id"]])
                await safe_send(ws, {"type": "room_created", "roomCode": code, "settings": settings})
                continue

            if msg_type == "room_set_access":
                if not ws_user:
                    continue
                code = normalize_room_code(str(data.get("roomCode") or (current_room.code if current_room else "")))
                if not code:
                    continue
                settings, err = store.set_room_access(
                    code, ws_user["id"], str(data.get("accessMode") or ""), title=data.get("title")
                )
                if err or not settings:
                    await safe_send(ws, {"type": "social_error", "message": err or "Permission denied."})
                    continue
                if code in rooms:
                    await broadcast_room(rooms[code], {"type": "room_permissions", "roomSettings": settings})
                await notify_friends_of(ws_user["id"])
                member_ids = [m["id"] for m in settings.get("members", [])]
                if member_ids:
                    await push_social_to_users(member_ids)
                await safe_send(ws, {"type": "social_toast", "message": f"Room {code} access: {settings['accessMode']}"})
                continue

            if msg_type == "room_member_set":
                if not ws_user:
                    continue
                code = normalize_room_code(str(data.get("roomCode") or (current_room.code if current_room else "")))
                if not code:
                    continue
                settings, err = store.set_room_member(
                    code, ws_user["id"], str(data.get("username") or ""), bool(data.get("add"))
                )
                if err or not settings:
                    await safe_send(ws, {"type": "social_error", "message": err or "Could not update member."})
                    continue
                if code in rooms:
                    await broadcast_room(rooms[code], {"type": "room_permissions", "roomSettings": settings})
                target_u = store.get_user_by_username(str(data.get("username") or ""))
                await push_social_to_users([ws_user["id"]] + ([target_u["id"]] if target_u else []))
                await safe_send(ws, {"type": "social_toast", "message": "Room members updated"})
                continue

            if msg_type == "room_forget":
                if not ws_user:
                    continue
                code = normalize_room_code(str(data.get("roomCode") or ""))
                if code:
                    if current_room and current_room.code == code and current_client:
                        await remove_client(current_room, current_client)
                        current_room = None
                        current_client = None
                    deleted_owner, affected = store.delete_or_forget_room(ws_user["id"], code)
                    if deleted_owner and code in rooms:
                        live_rm = rooms.pop(code)
                        await stop_room_stream(live_rm, delete_source=True)
                        await broadcast_room(
                            live_rm,
                            {"type": "room_deleted", "roomCode": code, "message": f"Room {code} was deleted by the owner."},
                        )
                    await push_social_to_users(affected or [ws_user["id"]])
                    await notify_friends_of(ws_user["id"])
                    await safe_send(ws, {
                        "type": "social_toast",
                        "message": f"Deleted room {code}" if deleted_owner else f"Removed room {code}",
                    })
                continue

            if msg_type == "social_refresh":
                if ws_user:
                    await safe_send(ws, {"type": "social_state", "user": ws_user, **build_social_snapshot(ws_user["id"])})
                continue

            if msg_type == "leave_room":
                if current_room and current_client:
                    await remove_client(current_room, current_client)
                    current_room = None
                    current_client = None
                    if ws_user:
                        await notify_friends_of(ws_user["id"])
                continue

            if msg_type == "join":
                if not ws_user and data.get("token"):
                    maybe_u = store.verify_session(str(data.get("token") or ""))
                    if maybe_u:
                        bind_ws_user(maybe_u)
                if not ws_user:
                    await safe_send(ws, {
                        "type": "join_error",
                        "code": "auth_required",
                        "message": "Please sign in with your username and password first.",
                    })
                    continue

                if current_room and current_client:
                    await remove_client(current_room, current_client)
                    current_room = None
                    current_client = None

                code = normalize_room_code(str(data.get("roomCode") or "").strip())
                if not code:
                    await safe_send(ws, {
                        "type": "join_error",
                        "code": "room_not_found",
                        "message": "Enter a valid room code to join.",
                    })
                    continue

                allowed, reason, rmeta = store.can_user_join_room(code, ws_user["id"])
                if not allowed or rmeta is None:
                    await safe_send(ws, {
                        "type": "join_error",
                        "code": "room_not_found" if rmeta is None else "room_locked",
                        "roomCode": code,
                        "message": reason or "Room does not exist or access denied.",
                    })
                    continue

                store.record_saved_room(ws_user["id"], code)
                name = ws_user["displayName"] or ws_user["username"]

                room = rooms.get(code)
                if room is None:
                    room = Room(code=code)
                    rooms[code] = room

                client_id = secrets.token_hex(6)
                client = Client(
                    client_id=client_id,
                    name=name,
                    ws=ws,
                    user_id=ws_user["id"],
                    username=ws_user["username"],
                )
                room.clients[client_id] = client
                if room.host_id is None or rmeta["ownerId"] == ws_user["id"]:
                    room.host_id = client_id

                current_room = room
                current_client = client

                await safe_send(ws, room_snapshot(room, client))
                await broadcast_room(
                    room,
                    {
                        "type": "peer_joined",
                        "peer": client.to_public(),
                        "peers": [c.to_public() for c in room.clients.values()],
                        "hostId": room.host_id,
                        "serverTime": now_ms(),
                    },
                    exclude_id=client_id,
                )
                await notify_friends_of(ws_user["id"])
                continue

            if current_room is None or current_client is None:
                continue

            if msg_type in ("host_pick", "host_convert"):
                await safe_send(ws, {"type": "open_convert_modal"})
                continue

            if msg_type == "set_url_media":
                raw_url = str(data.get("url") or "").strip()[:1000]
                if not raw_url:
                    continue
                await stop_room_stream(current_room, delete_source=True)
                kind = str(data.get("kind") or "video")[:24]
                video_id = str(data.get("videoId") or "")[:32] or None
                title = str(data.get("title") or raw_url)[:160]
                current_room.shared_url = {
                    "url": raw_url,
                    "kind": kind,
                    "videoId": video_id,
                    "title": title,
                    "resumePosition": get_resume_position(current_room.code, title),
                }
                ts = now_ms()
                current_room.playback = PlaybackState(
                    is_playing=False,
                    position=0.0,
                    playback_rate=1.0,
                    updated_at=ts,
                    updated_by=current_client.client_id,
                )
                await broadcast_room(
                    current_room,
                    {
                        "type": "room_url_media",
                        "media": current_room.shared_url,
                        "playback": current_room.playback.to_dict(),
                        "actorName": current_client.name,
                    },
                )

            elif msg_type == "playback_update":
                action = str(data.get("action") or "")
                ts = now_ms()
                pb = current_room.playback

                if "position" in data and isinstance(data["position"], (int, float)):
                    pb.position = max(0.0, float(data["position"]))
                else:
                    pb.position = pb.current_position(ts)

                if "playbackRate" in data and isinstance(data["playbackRate"], (int, float)):
                    rate = float(data["playbackRate"])
                    pb.playback_rate = min(max(rate, 0.25), 4.0)

                if action == "play":
                    pb.is_playing = True
                elif action == "pause":
                    pb.is_playing = False
                elif action in ("seek", "rate"):
                    if isinstance(data.get("isPlaying"), bool):
                        pb.is_playing = data["isPlaying"]

                pb.updated_at = ts
                pb.updated_by = current_client.client_id

                active_name = (
                    (current_room.host_stream.name if current_room.host_stream else None)
                    or (current_room.shared_url.get("title") if current_room.shared_url else None)
                    or current_client.media_name
                )
                active_dur = (
                    current_room.host_stream.duration
                    if current_room.host_stream
                    else current_client.media_duration
                )
                save_resume_position(current_room.code, active_name, pb.position, active_dur)

                await broadcast_room(
                    current_room,
                    {
                        "type": "playback_sync",
                        "action": action,
                        "actorId": current_client.client_id,
                        "actorName": current_client.name,
                        "serverTime": ts,
                        "playback": pb.to_dict(),
                    },
                )

            elif msg_type == "switch_audio_track":
                hs = current_room.host_stream
                if not hs or not hs.source_path or not hs.source_path.is_file():
                    await safe_send(ws, {"type": "host_stream_error", "message": "Source movie unavailable to switch audio track."})
                    continue
                audio_idx = int(data.get("audioIndex") or 0)
                cur_pos = current_room.playback.current_position(now_ms())
                seek_pos = max(0.0, cur_pos - 1.0) if cur_pos > 15.0 else 0.0
                target_room = current_room
                actor_name = current_client.name
                actor_cid = current_client.client_id

                await broadcast_room(
                    target_room,
                    {"type": "host_stream_status", "status": "preparing", "fileName": hs.name},
                )

                async def _on_sw_ready(new_hs: CloudStreamState) -> None:
                    if target_room.code not in rooms:
                        await pipeline.stop_stream(new_hs)
                        return
                    old = target_room.host_stream
                    if old and old.stream_id != new_hs.stream_id:
                        await pipeline.stop_stream(old)
                    target_room.host_stream = new_hs
                    ts_sw = now_ms()
                    target_room.playback = PlaybackState(
                        is_playing=target_room.playback.is_playing,
                        position=0.0 if seek_pos > 0.5 else cur_pos,
                        playback_rate=target_room.playback.playback_rate,
                        updated_at=ts_sw,
                        updated_by=actor_cid,
                    )
                    await broadcast_room(
                        target_room,
                        {
                            "type": "host_stream",
                            "stream": new_hs.to_dict(),
                            "playback": target_room.playback.to_dict(),
                            "actorName": actor_name,
                        },
                    )

                async def _on_sw_subs(new_hs: CloudStreamState) -> None:
                    if target_room.code in rooms and target_room.host_stream and target_room.host_stream.stream_id == new_hs.stream_id:
                        await broadcast_room(
                            target_room,
                            {
                                "type": "host_subtitle",
                                "streamId": new_hs.stream_id,
                                "subtitleUrl": new_hs.subtitle_url,
                                "subtitleTracks": new_hs.subtitle_tracks,
                                "activeSub": new_hs.active_sub,
                            },
                        )

                async def _on_sw_err(err_msg: str) -> None:
                    if target_room.code in rooms:
                        await broadcast_room(target_room, {"type": "host_stream_error", "message": err_msg})

                try:
                    await pipeline.start_from_existing_file(
                        room_code=target_room.code,
                        display_name=hs.name,
                        source_path=hs.source_path,
                        audio_idx=audio_idx,
                        seek_start=seek_pos,
                        on_ready=_on_sw_ready,
                        on_subtitles=_on_sw_subs,
                        on_error=_on_sw_err,
                        resume_lookup=get_resume_position,
                    )
                except Exception as exc:
                    await safe_send(ws, {"type": "host_stream_error", "message": str(exc)})

            elif msg_type == "switch_sub_track":
                hs = current_room.host_stream
                if not hs:
                    continue
                sub_idx = int(data.get("subIndex") if data.get("subIndex") is not None else -1)
                if sub_idx < 0 or sub_idx >= len(hs.subtitle_tracks):
                    hs.active_sub = -1
                    hs.subtitle_url = None
                else:
                    hs.active_sub = sub_idx
                    hs.subtitle_url = hs.subtitle_tracks[sub_idx]["url"]
                await broadcast_room(
                    current_room,
                    {
                        "type": "host_subtitle",
                        "streamId": hs.stream_id,
                        "subtitleUrl": hs.subtitle_url,
                        "subtitleTracks": hs.subtitle_tracks,
                        "activeSub": hs.active_sub,
                    },
                )

            elif msg_type == "media_info":
                raw_name = data.get("mediaName")
                current_client.media_name = str(raw_name)[:140] if raw_name else None
                dur = data.get("mediaDuration")
                current_client.media_duration = (
                    float(dur) if isinstance(dur, (int, float)) and dur >= 0 else None
                )
                size = data.get("mediaSize")
                current_client.media_size = (
                    int(size) if isinstance(size, int) and size >= 0 else None
                )
                await broadcast_room(
                    current_room,
                    {"type": "peers_updated", "peers": [c.to_public() for c in current_room.clients.values()]},
                )

            elif msg_type == "chat":
                text = str(data.get("text") or "").strip()
                if not text:
                    continue
                entry = {
                    "id": secrets.token_hex(6),
                    "senderId": current_client.client_id,
                    "senderName": current_client.name,
                    "text": text[:800],
                    "timestamp": now_ms(),
                }
                current_room.chat_history.append(entry)
                if len(current_room.chat_history) > MAX_CHAT_HISTORY:
                    current_room.chat_history = current_room.chat_history[-MAX_CHAT_HISTORY:]
                await broadcast_room(current_room, {"type": "chat", "message": entry})

            elif msg_type == "reaction":
                emoji = str(data.get("emoji") or "").strip()[:12]
                if not emoji:
                    continue
                await broadcast_room(
                    current_room,
                    {
                        "type": "reaction",
                        "senderId": current_client.client_id,
                        "senderName": current_client.name,
                        "emoji": emoji,
                        "timestamp": now_ms(),
                    },
                )

            elif msg_type == "call_state":
                current_client.cam_on = bool(data.get("camOn"))
                current_client.mic_on = bool(data.get("micOn"))
                await broadcast_room(
                    current_room,
                    {"type": "peers_updated", "peers": [c.to_public() for c in current_room.clients.values()]},
                )

            elif msg_type in (
                "webrtc_offer",
                "webrtc_answer",
                "webrtc_ice",
                "webrtc_hangup",
                "screen_offer",
                "screen_answer",
                "screen_ice",
                "screen_stop",
            ):
                target_id = data.get("targetId")
                payload = {
                    "type": msg_type,
                    "fromId": current_client.client_id,
                    "fromName": current_client.name,
                    "data": data.get("data"),
                }
                if isinstance(target_id, str) and target_id in current_room.clients:
                    await safe_send(current_room.clients[target_id].ws, payload)
                else:
                    await broadcast_room(current_room, payload, exclude_id=current_client.client_id)

    except Exception:
        log.exception("Unhandled error inside WebSocket handler")
    finally:
        old_uid = ws_user["id"] if ws_user else None
        if old_uid and old_uid in online_users:
            online_users[old_uid].discard(ws)
            if not online_users[old_uid]:
                online_users.pop(old_uid, None)
        if current_room and current_client:
            await remove_client(current_room, current_client)
        if old_uid:
            await notify_friends_of(old_uid)

    return ws


# ---------------- App Lifecycle & Cleanup Reaper ----------------

async def _maintenance_reaper_loop(app: web.Application) -> None:
    while True:
        try:
            await asyncio.sleep(900)
            active_prefixes = {
                rm.host_stream.storage_prefix
                for rm in rooms.values()
                if rm.host_stream is not None
            }
            stats = await storage.enforce_budget_and_ttl(active_prefixes=active_prefixes)
            # Clean orphaned partial upload files older than 6 hours
            now = time.time()
            active_src_paths = {
                rm.host_stream.source_path
                for rm in rooms.values()
                if rm.host_stream and rm.host_stream.source_path
            }
            for uid, sess in list(pipeline.uploads.items()):
                if now - sess.created_at > 6 * 3600 and sess.part_path not in active_src_paths:
                    sess.cancelled = True
                    sess.data_event.set()
                    try:
                        sess.part_path.unlink(missing_ok=True)
                    except Exception:
                        pass
                    pipeline.uploads.pop(uid, None)
            if stats.get("removed"):
                log.info("Storage reaper run: %s", stats)
        except asyncio.CancelledError:
            break
        except Exception:
            log.exception("Storage reaper error")


REAPER_TASK_KEY = web.AppKey("reaper_task", asyncio.Task)


async def on_startup(app: web.Application) -> None:
    app[REAPER_TASK_KEY] = asyncio.create_task(_maintenance_reaper_loop(app))
    log.info(
        "TwoGether Cloud listening (storage=%s, ffmpeg=%s, encoder=%s, max_upload=%dMB, data_dir=%s)",
        storage.backend_name,
        "yes" if FFMPEG_BIN else "no",
        H264_ENCODER_ARGS,
        pipeline.max_upload_bytes // (1024 * 1024),
        DATA_DIR,
    )


async def on_cleanup(app: web.Application) -> None:
    reaper = app.get(REAPER_TASK_KEY)
    if reaper and not reaper.done():
        reaper.cancel()
        try:
            await reaper
        except asyncio.CancelledError:
            pass
    for rm in list(rooms.values()):
        await stop_room_stream(rm, delete_source=True)


def create_app() -> web.Application:
    app = web.Application(
        middlewares=[cors_middleware],
        client_max_size=CHUNK_READ_LIMIT + 1024 * 1024,
    )
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    app.router.add_get("/", handle_index)
    app.router.add_get("/room/{code}", handle_index)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/manifest.webmanifest", handle_manifest)
    app.router.add_get("/sw.js", handle_sw)
    app.router.add_get("/robots.txt", handle_robots)
    app.router.add_get("/sitemap.xml", handle_sitemap)
    app.router.add_get("/static/{tail:.*}", handle_static)

    app.router.add_get("/api/auth/google/start", handle_google_start)
    app.router.add_get("/api/auth/google/callback", handle_google_callback)
    app.router.add_post("/api/uploads/init", handle_upload_init)
    app.router.add_post("/api/uploads/{upload_id}/chunk", handle_upload_chunk)
    app.router.add_post("/api/uploads/{upload_id}/finish", handle_upload_finish)
    app.router.add_post("/api/uploads/{upload_id}/cancel", handle_upload_cancel)

    app.router.add_get("/media/{stream_id}/{filename}", handle_signed_media)
    app.router.add_get("/proxy", handle_proxy)
    app.router.add_get("/extension.zip", handle_extension_zip)
    app.router.add_get("/converter.zip", handle_converter_zip)
    app.router.add_get("/ws", handle_ws)
    return app


if __name__ == "__main__":
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    web.run_app(create_app(), host=host, port=port, print=None)
