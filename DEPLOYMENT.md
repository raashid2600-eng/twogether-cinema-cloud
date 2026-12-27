# TwoGether Cinema Cloud — Architecture, Free-Tier Limits & Deployment Guide

TwoGether Cinema Cloud runs 24/7 independently of your laptop with **progressive instant HLS playback**:

1. User picks a movie (`.mkv`, `.mp4`, `10-bit HEVC`, `.avi`, etc.) in the browser.
2. Browser streams 2 MB chunks to `/api/uploads/init` -> `/chunk` -> `/finish`.
3. As soon as the first 4 MB arrive (for MKV/WebM/AVI/faststart MP4), `ffmpeg` starts transcoding progressively into 4-second HLS `.ts` segments (`-c:v copy` automatically when source video is already compatible H.264!).
4. Each completed segment and updated `index.m3u8` is uploaded immediately to **Cloudflare R2** (or persistent disk fallback).
5. Playback starts in sync for both viewers as soon as the first **2 HLS segments (~4–8 seconds)** are available, while upload and remaining conversion continue in the background.

---

## Realistic Free-Tier Provider Breakdown (Zero-Sleep vs Limits)

| Component | Recommended Zero-Cost Option | Hard Free Limits | Sleeps / Caveats |
|---|---|---|---|
| **Static Frontend** | **Cloudflare Pages** (`frontend/`) | Unlimited bandwidth & requests, 500 builds/mo, `$0` | Never sleeps. Connect custom domain or use `*.pages.dev`. |
| **Object Storage (HLS + Media)** | **Cloudflare R2** | **10 GB/month** storage, **1M** Class A writes/mo, **10M** Class B reads/mo, **$0 egress bandwidth** | Requires credit/debit card on file for R2 activation (zero charge within 10 GB; server enforces `STORAGE_MAX_GB=9.0` & 24h TTL auto-cleanup). |
| **24/7 No-Sleep Compute + FFmpeg** | **Oracle Cloud Always Free ARM VM** (`VM.Standard.A1.Flex`) | Up to **4 ARM OCPUs / 24 GB RAM / 200 GB block volume**, 10 TB/mo egress, **$0/mo** | **Never sleeps.** Requires card verification during Oracle signup (card is not billed on Always Free tier). |
| **No-Card Compute Option (With Tradeoffs)** | **Render Free** (`render.yaml`) | **0.1 CPU / 512 MB RAM**, 750 hrs/mo, `$0`, no card required | **Sleeps after 15 min** inactivity & **512 MB RAM is too small** for live 10-bit HEVC FFmpeg transcoding (works for H.264 `-c:v copy`, YouTube, Drive links, Screen Share, Calls). |
| **Hugging Face Docker Spaces** | **No longer free** (`402` PRO required) | Requires paid **HF PRO** (`$9/mo`) for `cpu-basic` Docker/Gradio | Only Static Spaces remain free on Hugging Face without PRO. |

---

## Option A: Deploy 24/7 Zero-Sleep Stack (Cloudflare R2 + Oracle Always Free ARM + Cloudflare Pages)

### 1. Create a Cloudflare R2 Bucket (10 GB Free, Zero Egress Fees)
1. Sign in to Cloudflare -> **R2 Object Storage** -> **Create bucket** named `twogether-media`.
2. Go to **Manage R2 API Tokens** -> **Create API Token** with **Object Read & Write** scoped to `twogether-media`.
3. Copy:
   - `R2_ACCOUNT_ID`
   - `R2_ACCESS_KEY_ID`
   - `R2_SECRET_ACCESS_KEY`
   - `R2_BUCKET_NAME=twogether-media`
4. *(Recommended)* Set `R2_PRESIGN_REDIRECT=1` so `.ts` video segments 302-redirect directly from Cloudflare R2 edge (and configure bucket CORS to allow `GET` from your Cloudflare Pages / backend domain).

### 2. Launch 24/7 Zero-Sleep Backend on Oracle Cloud Always Free ARM
1. Create an Ubuntu 22.04/24.04 instance (`VM.Standard.A1.Flex`, e.g., **2 OCPU + 12 GB RAM**, **$0 Always Free**).
2. Open ingress ports **80** and **443** in Oracle VCN Security List **and** firewall (`iptables`/`ufw`).
3. SSH into the VM and install Docker:
   ```bash
   curl -fsSL https://get.docker.com | sh
   sudo usermod -aG docker $USER
   git clone https://github.com/raashid2600-eng/twogether-cinema-cloud.git
   cd twogether-cinema-cloud
   ```
4. Create `.env` from `.env.example`:
   ```bash
   cp .env.example .env
   python3 -c "import secrets; print('MEDIA_SIGNING_SECRET=' + secrets.token_hex(32))" >> .env
   # Edit .env and add DOMAIN_NAME=cinema-api.yourdomain.com (or <VM_IP>.sslip.io), R2_* keys, CORS_ALLOWED_ORIGINS
   ```
5. Start the 24/7 server + Caddy automatic HTTPS proxy:
   ```bash
   docker compose up -d --build
   ```
6. Verify `https://YOUR_DOMAIN/health` returns `{"status": "ok", "storageBackend": "r2", ...}`.

### 3. Host Static Frontend on Cloudflare Pages (Optional Split) or Use Built-in Origin
You already get the full UI directly on your backend HTTPS domain (`https://YOUR_DOMAIN/`).
To host the frontend separately on Cloudflare Pages edge CDN:
1. Edit `frontend/static/config.js`:
   ```js
   window.TWOGETHER_CONFIG = {
     apiBase: 'https://YOUR_BACKEND_DOMAIN',
     wsBase: 'wss://YOUR_BACKEND_DOMAIN',
   };
   ```
2. Set `CORS_ALLOWED_ORIGINS=https://your-site.pages.dev` and `FRONTEND_URL=https://your-site.pages.dev` in backend `.env` and restart (`docker compose restart twogether`).
3. In Cloudflare Dashboard -> **Workers & Pages** -> **Create** -> **Pages** -> upload `frontend/` (or connect GitHub repo with Build output directory `frontend`, Build command empty).

---

### 1-Command Bare-Linux Install (Hoody / Ubuntu VPS)
Inside any Ubuntu/Debian machine with root/sudo:
```bash
curl -fsSL https://raw.githubusercontent.com/raashid2600-eng/twogether-cinema-cloud/main/setup_linux.sh | bash
```
It installs Python 3 + FFmpeg, sets up `.venv`, creates `.env` with a generated `MEDIA_SIGNING_SECRET`, configures 24/7 `systemd` (or background loop), and starts the server on port `8000`.

---

## Option B: Zero-Card Cloud Fallback (Render Free — With Limitations)
If you have no card for Oracle Cloud Always Free (`$0` verification):
1. Connect `https://github.com/raashid2600-eng/twogether-cinema-cloud` as a **Docker Web Service (Free Plan)** on Render (using `render.yaml`).
2. **Honest limitations:** Render Free provides **0.1 CPU / 512 MB RAM** and sleeps after **15 minutes** of zero requests. Real-time 10-bit HEVC transcoding will likely hit memory/CPU limits on Render Free; compatible H.264 MP4s (`-c:v copy`), YouTube, Google Drive/Dropbox links, Local File Sync, Screen Share, WebRTC Calls, and Accounts work cleanly.
3. *(Note: Hugging Face Docker Spaces previously offered free `cpu-basic`, but as of our live API check now returns `402 Payment Required` unless subscribed to HF PRO.)*

---

## Environment Variables Reference

| Variable | Default | Purpose |
|---|---|---|
| `HOST` | `0.0.0.0` | Bind address |
| `PORT` | `8000` | HTTP + WebSocket port (`7860` for HF Spaces) |
| `DATA_DIR` | `/data` (if writable) | Persistent database & local fallback media directory |
| `TWOGETHER_DB_PATH` | `$DATA_DIR/twogether.db` | SQLite path for users, sessions, friends, and room locks |
| `WORK_DIR` | `/tmp/twogether_work` | Temporary chunk upload & active FFmpeg segment scratch |
| `MEDIA_SIGNING_SECRET` | Random ephemeral per boot (set fixed!) | HMAC-SHA256 secret signing `/media/{stream_id}/*?token=...` |
| `MAX_UPLOAD_MB` | `2048` | Max uploaded movie size per session |
| `MEDIA_TTL_HOURS` | `24` | Auto-expire stored HLS streams older than N hours |
| `STORAGE_MAX_GB` | `9.0` | Auto-evict oldest streams before hitting R2 10 GB cap |
| `R2_ACCOUNT_ID` | unset | Cloudflare R2 account ID (enables R2 object storage) |
| `R2_ACCESS_KEY_ID` | unset | Cloudflare R2 S3 access key |
| `R2_SECRET_ACCESS_KEY` | unset | Cloudflare R2 S3 secret key |
| `R2_BUCKET_NAME` | `twogether-media` | R2 bucket name |
| `R2_PRESIGN_REDIRECT` | `0` | Set `1` to redirect `.ts`/`.vtt` fetches to signed R2 URLs |
| `CORS_ALLOWED_ORIGINS` | `*` | Allowed frontend origins for Cloudflare Pages split mode |
| `FRONTEND_URL` | unset | Redirect target after Google OAuth when frontend is separate |
| `GOOGLE_CLIENT_ID` / `SECRET` | unset | Optional Google Sign-In credentials |
