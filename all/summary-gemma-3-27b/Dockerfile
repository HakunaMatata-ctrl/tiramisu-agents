# Summary Worker (Gemma-2-27b via vLLM)
# Build:  docker build -t summary-qwen-3.8-27b:1.0.0 .
# For an AMD64 host (Wiki migration checklist):
#         docker buildx build --platform linux/amd64 -t summary-qwen-3.8-27b:1.0.0-amd .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY modules/ ./modules/

RUN mkdir -p /app/logs && useradd --create-home --uid 10001 worker && chown -R worker:worker /app
USER worker

CMD ["python", "main.py"]
