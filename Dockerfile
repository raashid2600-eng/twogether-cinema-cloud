FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /data /tmp/twogether_work && chmod 777 /data /tmp/twogether_work

ENV HOST=0.0.0.0
ENV PORT=8000
ENV DATA_DIR=/data
ENV WORK_DIR=/tmp/twogether_work
ENV TWOGETHER_CLOUD=1
ENV PYTHONUNBUFFERED=1

EXPOSE 8000 7860

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD curl -fsS "http://127.0.0.1:${PORT}/health" || exit 1

CMD ["python", "server.py"]
