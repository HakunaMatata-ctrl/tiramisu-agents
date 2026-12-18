# Document Extraction Agent

Extracts text and images from documents and stores page-level text results in Elasticsearch.

## Features

- Text extraction from PDF, Word, Excel, PowerPoint and text files.
- Embedded image extraction.
- Scanned PDF page rendering.
- Dynamic routing to default OCR and image captioning agents.
- PostgreSQL processing job tracking.
- RabbitMQ message consumption.
- Elasticsearch result indexing.

## Configuration

Configure the `.env` file with the connection settings for:

- RabbitMQ
- PostgreSQL
- Elasticsearch
- MinIO

The worker consumes messages from `document-extraction`.

Image destination queues are retrieved dynamically from PostgreSQL based on the enabled default image agents.

## Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

LibreOffice is required for legacy Office formats.

## Run

```bash
source .venv/bin/activate
python main.py
```

## Docker

```bash
docker compose up -d --build
```

## Processing Flow

1. Consume the document processing message.
2. Update the job status to `IN_PROGRESS`.
3. Download the document from MinIO.
4. Extract text and images.
5. Index text results in Elasticsearch.
6. Register extracted images and dispatch image processing jobs.
7. Update the document job status to `COMPLETED`.

## Integration Status

- Native document extraction: tested.
- Elasticsearch indexing: tested.
- Image extraction and scanned page rendering: locally tested.
- OCR and captioning dispatch: pending integration testing.
- UI display: requires backend support for page-level results.
- Docker deployment: not yet tested.


## Background Execution (tmux)

Run the worker in a persistent terminal session:

```bash
cd ~/Agents/document/document-extraction
tmux new -s document-extraction
source .venv/bin/activate
python main.py
```

Detach from the session using `Ctrl+B`, then `D`. The worker will continue running in the background.

### List running sessions

```bash
tmux ls
```

### Monitor logs

```bash
tail -f ~/Agents/document/document-extraction/document_processing.log
```

Press `Ctrl+C` to exit log monitoring without stopping the worker.

### Reattach to the worker

```bash
tmux attach -t document-extraction
```

### Stop the worker

Attach to the session and press `Ctrl+C` for a graceful shutdown.

### Notes

- Do not start multiple instances of the same worker unintentionally.
- tmux keeps the worker running after disconnecting from SSH.
- The worker must be restarted manually after a system reboot.
- Do not run the Docker and tmux deployments simultaneously.