# Risk Assessment Agent

A bilingual, evidence-based risk assessment worker using Gemma 3 27B through an OpenAI-compatible model API.

The worker analyzes extracted content from documents, audio and images.

## Configuration

| Setting | Value |
|---|---|
| Agent | risk-assessment-gemma-3-27b |
| Task code | risk-score |
| Queue | risk-assessment-gemma-3-27b |
| Languages | Arabic and English |
| Trigger | On-demand |
| Architecture | Linux AMD64 |

Service endpoints, credentials and model parameters are configured in `.env`.

## Processing Flow

1. Consume the processing message from RabbitMQ.
2. Validate the processing job in PostgreSQL.
3. Retrieve extracted content from Elasticsearch.
4. Generate a bilingual risk assessment.
5. Validate and store the result in Elasticsearch.
6. Update the processing job status.

## Risk Levels

| Level | Arabic |
|---|---|
| Low | منخفض |
| Medium | متوسط |
| High | مرتفع |
| Very High | مرتفع جداً |

The agent uses qualitative risk levels without numerical scores or weights.

## Result Format

The result follows the standard Tiramisu result envelope.

The nested result object contains:

    {
      "band": "medium",
      "text_ar": "...",
      "text_en": "..."
    }

The band is null when there is insufficient information to determine a risk level.

## Assessment Prompt

The general assessment methodology is stored in `risk_prompt.txt`.

The prompt is mounted as a read-only file inside the Docker container and can be replaced in the offline deployment directory without rebuilding the image.

Private assessment instructions must not be committed to Git or transferred to unauthorized environments.

## Local Installation

    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt

Configure `.env` using `.env.example` as a reference.

## Local Execution

    python main.py

## Background Execution

    tmux new -s risk-assessment-agent
    source .venv/bin/activate
    python main.py

Detach using Ctrl+B, then D.

Reattach:

    tmux attach -t risk-assessment-agent

Monitor logs:

    tail -f risk_assessment_processing.log

## Docker Build

Build the Linux AMD64 image in the connected development environment:

    docker buildx build --platform linux/amd64 \
      -t agents/risk-assessment-gemma-3-27b:amd64 \
      --load .

## Offline Deployment

Use the exported Docker image and the offline deployment configuration.

### Prerequisites

- Docker and Docker Compose installed.
- Internal RabbitMQ, PostgreSQL and Elasticsearch services available.
- Internal model API available with the configured model.
- Agent registered in the Tiramisu application.
- Required Elasticsearch result mapping available.

### First-Time Setup

1. Load the transferred image:

       gzip -dc risk-assessment-gemma-3-27b-amd64.tar.gz | docker load

2. Configure the internal service endpoints and credentials in `.env`.

3. Configure `risk_prompt.txt` within the offline environment.

4. Validate the deployment configuration:

       docker compose config --quiet

5. Start the worker using the offline Compose file:

       docker compose up -d --no-build --pull never

### Monitoring

    docker compose logs -f risk-assessment-worker

### Stop

    docker compose stop

Do not run Docker and tmux deployments simultaneously.

## Status

Under development.

Model inference, JSON validation, automatic reconnection and mocked worker pipeline tests have passed.

Application integration, live Elasticsearch mapping verification and end-to-end testing remain pending.

All analytical findings must be grounded in source evidence and remain subject to analyst verification.