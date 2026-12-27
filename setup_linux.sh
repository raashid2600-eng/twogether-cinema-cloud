#!/usr/bin/env bash
set -euo pipefail

# TwoGether Cinema Cloud — 1-Command Linux Setup (Hoody, Oracle Ubuntu, any VPS)
REPO_URL="${TWOGETHER_REPO_URL:-https://github.com/raashid2600-eng/twogether-cinema-cloud.git}"
APP_DIR="${TWOGETHER_APP_DIR:-$HOME/twogether-cinema-cloud}"
DATA_DIR="${TWOGETHER_DATA_DIR:-$HOME/twogether-data}"
PORT="${PORT:-8000}"

SUDO=""
if [ "$(id -u)" -ne 0 ] && command -v sudo >/dev/null 2>&1; then
  SUDO="sudo"
fi

echo "==> Installing system dependencies (Python 3, venv, FFmpeg, Git)..."
$SUDO apt-get update -y
$SUDO apt-get install -y python3 python3-venv python3-pip ffmpeg git curl ca-certificates

echo "==> Fetching TwoGether Cinema Cloud..."
if [ -d "$APP_DIR/.git" ]; then
  git -C "$APP_DIR" fetch --all
  git -C "$APP_DIR" reset --hard origin/main
else
  git clone "$REPO_URL" "$APP_DIR"
fi

mkdir -p "$DATA_DIR" /tmp/twogether_work
cd "$APP_DIR"

echo "==> Creating Python virtual environment..."
python3 -m venv .venv
"$APP_DIR/.venv/bin/pip" install --upgrade pip >/dev/null
"$APP_DIR/.venv/bin/pip" install -r requirements.txt

ENV_FILE="$APP_DIR/.env"
if [ ! -f "$ENV_FILE" ]; then
  SIGN_SECRET="$("$APP_DIR/.venv/bin/python" -c "import secrets; print(secrets.token_hex(32))")"
  cat > "$ENV_FILE" <<EOF
HOST=0.0.0.0
PORT=$PORT
TWOGETHER_CLOUD=1
DATA_DIR=$DATA_DIR
TWOGETHER_DB_PATH=$DATA_DIR/twogether.db
WORK_DIR=/tmp/twogether_work
MEDIA_SIGNING_SECRET=$SIGN_SECRET
MAX_UPLOAD_MB=2048
MEDIA_TTL_HOURS=24
STORAGE_MAX_GB=12.0
CORS_ALLOWED_ORIGINS=*
EOF
  echo "==> Generated $ENV_FILE with unique signing secret."
fi

if command -v systemctl >/dev/null 2>&1 && systemctl list-units >/dev/null 2>&1; then
  echo "==> Installing systemd service (auto-start 24/7)..."
  RUN_USER="$(id -un)"
  SERVICE_FILE="/etc/systemd/system/twogether-cinema.service"
  $SUDO tee "$SERVICE_FILE" >/dev/null <<EOF
[Unit]
Description=TwoGether Cinema Cloud Server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$RUN_USER
WorkingDirectory=$APP_DIR
EnvironmentFile=$ENV_FILE
ExecStart=$APP_DIR/.venv/bin/python $APP_DIR/server.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF
  $SUDO systemctl daemon-reload
  $SUDO systemctl enable twogether-cinema.service
  $SUDO systemctl restart twogether-cinema.service
else
  echo "==> Starting TwoGether Cinema Cloud with auto-restart supervisor..."
  pkill -f "$APP_DIR/server.py" || true
  cat > "$APP_DIR/run_forever.sh" <<EOF
#!/usr/bin/env bash
set -a
source "$ENV_FILE"
set +a
while true; do
  "$APP_DIR/.venv/bin/python" "$APP_DIR/server.py" >> "$DATA_DIR/server.log" 2>&1 || true
  sleep 2
done
EOF
  chmod +x "$APP_DIR/run_forever.sh"
  nohup "$APP_DIR/run_forever.sh" >/dev/null 2>&1 &
fi

echo "==> Waiting for http://127.0.0.1:$PORT/health ..."
for _ in $(seq 1 20); do
  if curl -fsS "http://127.0.0.1:$PORT/health" 2>/dev/null; then
    echo ""
    echo "SUCCESS! TwoGether Cinema Cloud is running on port $PORT."
    echo "On Hoody: expose port $PORT in your Hoody Ports/Dashboard panel to get your public HTTPS URL!"
    exit 0
  fi
  sleep 1
done

echo "WARNING: Server did not answer on port $PORT yet. Check logs in $DATA_DIR/server.log or journalctl -u twogether-cinema -n 50"
exit 1
