# Risk Assessment Worker (Gemma 3 27B via MLX/vLLM)

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY modules/ ./modules/

RUN mkdir -p /app/logs && \
    useradd --create-home --uid 10001 worker && \
    chown -R worker:worker /app

USER worker

CMD ["python", "main.py"]