# Risk Assessment Agent (Gemma 3 27B)

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY modules/ ./modules/
COPY risk_prompt.txt /app/risk_prompt.txt
COPY evaluate_prompt.py /app/evaluate_prompt.py
COPY test_cases.json /app/test_cases.json

RUN useradd --create-home --uid 10001 worker \
    && chown -R worker:worker /app

USER worker

CMD ["python", "main.py"]