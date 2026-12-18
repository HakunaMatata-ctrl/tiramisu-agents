
#!/usr/bin/env python3
"""
Document Extraction Worker

Consumes the document-extraction queue, extracts document text
and images, stores text results in Elasticsearch, and dispatches
extracted images to default OCR and image captioning agents.

Usage: python main.py
"""

import logging
import os
import signal
import sys
import threading

from modules import config, database, elasticsearch_utils
from modules import image_extractor
from modules.processing import DocumentWorker
from modules.rabbitmq_utils import consume_messages

logger = logging.getLogger(__name__)


def main() -> None:

    # Configure logging
    logging.basicConfig(
        level=getattr(
            logging,
            config.LOG_LEVEL.upper(),
            logging.INFO,
        ),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(config.LOG_FILE),
        ],
        force=True,
    )

    logger.info("=== DOCUMENT EXTRACTION WORKER STARTING ===")

    rabbit_cfg = config.RABBITMQ_CONFIG
    pg_cfg = config.PG_CONFIG
    es_cfg = config.ELASTICSEARCH_CONFIG

    logger.info(
        "RabbitMQ      : %s:%s queue=%s",
        rabbit_cfg["host"],
        rabbit_cfg["port"],
        rabbit_cfg["queue"],
    )

    logger.info(
        "PostgreSQL    : %s:%s/%s",
        pg_cfg["host"],
        pg_cfg["port"],
        pg_cfg["dbname"],
    )

    logger.info(
        "Elasticsearch : %s index=%s",
        es_cfg["endpoint"],
        es_cfg["index"],
    )

    logger.info(
        "MinIO         : %s bucket=%s",
        config.S3_ENDPOINT,
        config.S3_BUCKET,
    )

    es_client = None

    try:
        os.makedirs(
            config.TEMP_DIRECTORY,
            exist_ok=True,
        )

        # Check PostgreSQL
        missing_columns = database.check_job_table(pg_cfg)

        if missing_columns:
            raise RuntimeError(
                f"Missing database columns: {missing_columns}"
            )

        # Check Elasticsearch
        es_client = elasticsearch_utils.get_elasticsearch_client(
            es_cfg
        )

        elasticsearch_utils.ensure_result_index(
            es_client,
            es_cfg["index"],
        )

        # Check MinIO
        minio_client = image_extractor.get_minio_client()

        if not minio_client.bucket_exists(config.S3_BUCKET):
            raise RuntimeError(
                f"MinIO bucket not found: {config.S3_BUCKET}"
            )

        logger.info("MinIO connection verified")

        # Check available default image agents
        agents = database.get_default_image_agents(pg_cfg)

        for agent in agents:
            logger.info(
                "Default image agent: %s task=%s queue=%s",
                agent["agent_name"],
                agent["task_code"],
                agent["queue_name"],
            )

        if not agents:
            logger.warning(
                "No default image agents configured"
            )

        # Initialize document worker
        worker = DocumentWorker(
            pg_cfg,
            es_cfg,
            es_client,
            rabbit_cfg,
        )

        # Graceful shutdown
        stop_event = threading.Event()

        def request_stop(signum, _frame):
            logger.info(
                "Received signal %s; stopping after current job",
                signum,
            )
            stop_event.set()

        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)

        # Start RabbitMQ consumer
        logger.info("=== DOCUMENT EXTRACTION WORKER READY ===")

        consume_messages(
            rabbit_cfg,
            worker.handle_message,
            stop_event,
        )

        logger.info("Document worker stopped")

    except Exception as exc:
        logger.critical(
            "Document worker failed: %s",
            exc,
            exc_info=True,
        )
        sys.exit(1)

    finally:
        if es_client is not None:
            es_client.close()


if __name__ == "__main__":
    main()
