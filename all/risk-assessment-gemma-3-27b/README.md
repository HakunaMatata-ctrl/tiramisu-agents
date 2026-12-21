# Risk Assessment Agent

A bilingual, evidence-based risk assessment agent using
Gemma 3 27B through an OpenAI-compatible model API.

## Configuration

| Parameter | Value |
|---|---|
| Agent | risk-assessment-gemma-3-27b |
| Task code | risk-score |
| Queue | risk-assessment-gemma-3-27b |
| Languages | Arabic and English |

## Risk Levels

- Low
- Medium
- High
- Very High

## Result Format

The agent follows the standard Tiramisu result envelope.

The result object contains:

    {
      "band": "medium",
      "text_ar": "...",
      "text_en": "..."
    }

No numerical scores or weights are used.
The band is null when information is insufficient.

## Assessment Prompt

The general assessment methodology is stored in
risk_prompt.txt.

The prompt can be replaced in the offline deployment
environment without rebuilding the Docker image.

Private assessment instructions must not be committed.

## Build

    docker buildx build --platform linux/amd64 \
      -t agents/risk-assessment-gemma-3-27b:amd64 --load .

## Configuration

Configure the required internal services in .env:

- RabbitMQ
- PostgreSQL
- Elasticsearch
- Model API

## Status

Under development. Model inference, JSON validation,
automatic reconnection and mocked processing tests passed.

Application integration and end-to-end testing are pending.
