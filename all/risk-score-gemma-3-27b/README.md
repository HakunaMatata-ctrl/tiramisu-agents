# Risk Assessment Agent

Risk assessment worker for intelligence and law enforcement analysis, using Gemma 3 27B through an OpenAI-compatible model API.

The worker is designed to analyze extracted content from audio, documents and images, with a focus on the United Arab Emirates.

**Status:** Under development. Analytical prompt, scoring methodology and result schema are pending team agreement.

## Configuration

| Setting | Value |
|---|---|
| Queue | `risk-score-gemma-3-27b` |
| Model | `mlx-community/gemma-3-27b-it-4bit` |
| Model API | `http://192.168.1.177:8007/v1` |
| Elasticsearch index | `sent-v1` |
| Trigger | On-demand |

Service connections, credentials, model parameters and logging settings are configured in `.env`.

## Structure

```text
risk-score-gemma-3-27b/
├── main.py
├── modules/
│   ├── __init__.py
│   ├── config.py
│   ├── database.py
│   ├── elasticsearch_utils.py
│   ├── rabbitmq_utils.py
│   ├── vllm_client.py
│   ├── prompts.py
│   └── processing.py
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
├── .env
└── README.md
```

## Processing Flow

1. Consume the processing message from RabbitMQ.
2. Validate the job and source information in PostgreSQL.
3. Retrieve extracted content from Elasticsearch.
4. Perform risk assessment using the configured model.
5. Validate and store structured results in Elasticsearch.
6. Update the processing job status in PostgreSQL.

## Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Local Execution

Run only after the analytical implementation has been completed and tested.

```bash
source .venv/bin/activate
python main.py
```

## Background Execution (tmux)

```bash
cd ~/Agents/all/risk-score-gemma-3-27b
tmux new -s risk-score-agent
source .venv/bin/activate
python main.py
```

Detach using `Ctrl+B`, then `D`.

List sessions:

```bash
tmux ls
```

Monitor logs:

```bash
tail -f risk_processing.log
```

Reattach:

```bash
tmux attach -t risk-score-agent
```

To stop the worker, attach to the session and press `Ctrl+C`.

The worker must be restarted manually after a system reboot.

## Docker Execution

```bash
docker compose up -d --build
```

Monitor logs:

```bash
docker compose logs -f risk-worker
```

Stop:

```bash
docker compose down
```

Do not run Docker and tmux deployments simultaneously.

## Pending Development

- Final analytical system prompt.
- UAE national relevance assessment.
- Analysis of explicitly expressed positions.
- Risk categories and scoring methodology.
- Evidence validation.
- Final Elasticsearch result structure.
- Risk-specific processing implementation.
- Integration testing and deployment.

All analytical findings must be grounded in source evidence and subject to analyst verification.