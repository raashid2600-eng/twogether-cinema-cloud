---
title: TwoGether Cinema Cloud
emoji: "\U0001F3AC"
colorFrom: pink
colorTo: purple
sdk: docker
app_port: 8000
pinned: false
---

# TwoGether Cinema Cloud

24/7 cloud-hosted private watch-party cinema with synchronized playback, progressive instant HLS streaming for MKV / HEVC / MP4 movies, embedded subtitles & multi-audio tracks, YouTube & link watch parties, WebRTC voice/video calls, saved `@username` accounts, friends list, and room access locks.

## Key Capabilities

- **Instant Progressive Cloud Streaming**: Upload movies in 2 MB HTTP chunks; FFmpeg begins HLS segmentation immediately and publishes segments progressively so both viewers start watching within seconds without waiting for full conversion.
- **Persistent Cloud Object Storage**: Supports **Cloudflare R2** (`boto3` S3v4 + HMAC-signed `/media/{stream_id}/*?token=...` URLs) with automatic persistent disk fallback (`DATA_DIR/media`) and 24-hour / 9 GB budget reaper.
- **Cloud-Native `aiohttp` Architecture**: Single `aiohttp` server (HTTP + WebSockets + progressive upload + signed media + SSRF-safe proxy) ready for Docker / Hugging Face Spaces (`sdk: docker`, `app_port: 8000`), Oracle Cloud Always Free ARM (`docker-compose.yml` + `Caddyfile`), and optional Cloudflare Pages static frontend (`frontend/`).
- **Full Feature Parity**: Real-time play/pause/seek sync, YouTube watch parties, Local File Sync, WebRTC voice/video call HUD & screen share, embedded + `.SRT`/`.VTT` subtitles, saved accounts, friends, room permissions, and PWA support.

See [DEPLOYMENT.md](./DEPLOYMENT.md) for architecture details, realistic free-tier limits, environment variables, and step-by-step deployment instructions.

## Local Quick Start

```bash
python -m venv .venv
.venv/Scripts/activate   # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
python server.py
```

Open `http://localhost:8000`.
