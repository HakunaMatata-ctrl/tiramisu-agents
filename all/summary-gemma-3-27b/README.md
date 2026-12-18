# Summary Agent — Gemma 3 27B

Generates summaries from extracted audio, document and image content. Content is summarized in its original language, then translated into English and Arabic in a single model request.

## Configuration

Connection settings and model parameters are configured in `.env`.

| Setting | Value |
| --- | --- |
| Model | `mlx-community/gemma-3-27b-it-4bit` |
| Model API | `http://192.168.1.177:8007/v1` |
| Queue | `summary-gemma-3-27b` |
| Task type | `summary` |
| Elasticsearch index | `sent-v1` |
| Output languages | English and Arabic |

Prompts are defined in `modules/prompts.py`.

## Processing Flow

1. Consume the processing message from RabbitMQ.
2. Validate the job in PostgreSQL.
3. Retrieve extracted content from Elasticsearch.
4. Summarize the content in its original language.
5. Generate English and Arabic versions in one model request.
6. Validate and store both versions in Elasticsearch.
7. Update the processing job status in PostgreSQL.

## Installation

```bash
cd ~/Agents/all/summary-gemma-3-27b
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Model Server

```bash
tmux new -s gemma-8007
```

```bash
/opt/homebrew/opt/vllm-metal/libexec/bin/mlx_lm.server \
  --model mlx-community/gemma-3-27b-it-4bit \
  --host 0.0.0.0 \
  --port 8007
```

Check the API:

```bash
curl http://localhost:8007/v1/models
```

## Local Execution

```bash
source .venv/bin/activate
python main.py
```

## Background Execution (tmux)

```bash
cd ~/Agents/all/summary-gemma-3-27b
tmux new -s summary-agent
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
tail -f summary_processing.log
```

Reattach:

```bash
tmux attach -t summary-agent
```

To stop the worker, allow active jobs to finish, attach to the session and press `Ctrl+C`.

The worker must be restarted manually after a system reboot.

## Docker Execution

Start the model server first.

```bash
docker compose up -d --build
```

Monitor logs:

```bash
docker compose logs -f summary-worker
```

Stop:

```bash
docker compose down
```

Do not run Docker and tmux deployments simultaneously.

## Elasticsearch Result

Both summaries are stored in a single document following the Wiki standard.

```json
{
  "result": {
    "text_en": "The meeting covered project progress and next steps.",
    "text_ar": "تناول الاجتماع تقدم المشروع والخطوات التالية."
  }
}
```

The `detected_language` field represents the original source language. Both output languages are generated regardless of `selected_language`.

Historical summaries use `result.text` and remain unchanged.

## Notes

- All model inference runs locally.
- Keep `.env`, `.venv` and runtime logs out of Git.
- Do not start duplicate worker instances.
- The application must support both `result.text_en` and `result.text_ar`.
- Live bilingual indexing and UI integration remain pending.