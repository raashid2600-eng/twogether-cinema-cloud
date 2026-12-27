# Specification — TwoGether Cinema Cloud

Status: FINALIZED

## Goal
Convert TwoGether Cinema into a 100% laptop-independent cloud platform inside `twogether-cinema-cloud` (`https://github.com/raashid2600-eng/twogether-cinema-cloud`) with:
- Public URL + 24/7 operation (no laptop dependency, no Tailscale).
- **Instant Progressive HLS Playback:** Upload via chunked HTTP stream -> FFmpeg generates progressive `.ts` HLS segments & `index.m3u8` immediately (piped during upload for streamable containers like MKV/WebM/TS/faststart MP4, or immediately post-upload for trailing-moov MP4) -> segments upload progressively to persistent S3/Cloudflare R2 storage -> playback starts on both clients after 2 segments (~4-8s) while FFmpeg & R2 uploads finish in background.
- **Zero Unnecessary Re-encoding:** Copy H.264 `yuv420p` within bitrate bounds; transcode HEVC/10-bit/VP9/AV1 cleanly to browser-compatible H.264/AAC HLS.
- **Preserved Features:** Accounts (`@username` + password + optional Google OAuth), Friends + Room Lock permissions, Room creation/joining, play/pause/seek clock-calibrated sync, YouTube watch parties, Drive/URL proxy, Local File Sync, Screen Share, Subtitles (`.srt`/`.vtt` + embedded extraction), WebRTC Voice/Video calls with hover-transparent HUD, PWA, and separated static frontend (`frontend/`) + Dockerized backend (`server.py` + `storage.py` + `media_pipeline.py`).
- **Security & Cleanup:** Room-scoped HMAC-signed `/media/...` access tokens, upload extension/size validation, env-var secrets only, CORS/WS origin enforcement, and automated TTL cleanup for expired uploads and streams in both temp disk and R2.
