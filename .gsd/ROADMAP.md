# Roadmap — TwoGether Cinema Cloud

### Phase 1: Cloud Storage, Progressive Upload & FFmpeg Pipeline
- [x] `storage.py`: S3/Cloudflare R2 persistent storage adapter + local disk fallback + HMAC-signed media URLs + TTL cleanup reaper.
- [x] `media_pipeline.py`: Chunked HTTP upload manager, MKV/WebM/faststart-MP4 progressive FFmpeg feeder, progressive HLS `.ts` & `index.m3u8` R2 uploader, embedded subtitle `.vtt` extraction, and audio track switching.

### Phase 2: Async Cloud Backend (`aiohttp`)
- [x] `server.py`: Ported HTTP + WebSocket `/ws` server to `aiohttp.web` supporting chunked upload API (`init`, `chunk`, `finish`, `cancel`), signed `/media/{stream_id}/{filename}`, `/proxy` (SSRF-protected), CORS, upload/file validation, and `social_store.py` auth/friends/locks.
- [x] Updated `Dockerfile`, `render.yaml`, `docker-compose.yml`, `Caddyfile`, `.env.example`, `README.md`, and `DEPLOYMENT.md` for Oracle Cloud Always Free ARM / Hugging Face Spaces / Cloudflare Pages + R2.

### Phase 3: Frontend Adaptation
- [x] Added runtime `static/config.js` (`apiBase` / `wsBase`) for split Cloudflare Pages static hosting + single-origin compatibility.
- [x] Updated UI (`Upload Movie` / `Upload & Stream Movie`) for HTTP chunked progressive upload without waiting for full conversion, keeping playback live while background upload completes and handling cross-origin `.vtt` subtitles.
- [x] Mirrored static bundle into `frontend/` for standalone Cloudflare Pages deployment.

### Phase 4: Local & Live Verification
- [x] Unit & server integration tests (`tests/test_cloud_pipeline.py`): 6/6 passed (`storage.py` local + mocked R2 S3 + TTL reaper, MP4 `moov` parser, progressive MKV HLS ready mid-upload, aiohttp WS + HTTP upload + signed media 403/200 + SSRF 403).
- [x] Multi-browser Edge CDP E2E test: 2 users registered, friended, joined room, uploaded HEVC `.mkv` -> progressive HLS playback & embedded `.vtt` subtitles + position sync across both browsers with `JS_ERRS: []`.
- [x] Push to `twogether-cinema-cloud` and verify original `twogether-cinema` / `TwoGether-App` untouched.
