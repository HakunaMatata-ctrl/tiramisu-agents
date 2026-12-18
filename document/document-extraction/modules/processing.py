
"""
Document job processing: one RabbitMQ message in, one outcome out.

Processing stages:
    1. Validate the incoming message.
    2. Validate the PostgreSQL processing job.
    3. Update job status to IN_PROGRESS.
    4. Download the document from MinIO.
    5. Extract and index document text.
    6. Extract and upload embedded images.
    7. Register images and create processing jobs.
    8. Publish image jobs to default agents.
    9. Update job status to COMPLETED.
    10. Clean temporary files and acknowledge.
"""

import logging
import os
import tempfile
from datetime import datetime, timezone
from typing import Any, Dict, Optional
import pika.exceptions

from modules import config
from modules import database
from modules import elasticsearch_utils
from modules import text_extractor_enhanced
from modules import image_extractor

from modules.rabbitmq_utils import (
    ACK,
    REJECT,
    REQUEUE,
    parse_message,
    publish_image_jobs,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Message contract
# ---------------------------------------------------------------------------

MESSAGE_FIELDS = (
    "workspace_id",
    "file_id",
    "file_name",
    "file_path",
    "file_type",
    "mime_type",
    "processing_job_id",
    "agent_id",
    "task_type",
    "selected_language",
    "source_processing_job_id",
)

NULLABLE_FIELDS = (
    "selected_language",
    "source_processing_job_id",
)


# ---------------------------------------------------------------------------
# Message validation
# ---------------------------------------------------------------------------

def validate_message(message: Dict[str, Any]) -> None:
    """Validate the standard document processing message."""

    missing = [
        field for field in MESSAGE_FIELDS
        if field not in message
    ]

    unexpected = sorted(
        set(message) - set(MESSAGE_FIELDS)
    )

    if missing or unexpected:
        raise ValueError(
            f"Invalid message contract: "
            f"missing={missing}, unexpected={unexpected}"
        )

    for field in MESSAGE_FIELDS:
        value = message[field]

        if value is None and field in NULLABLE_FIELDS:
            continue

        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"Invalid message field: {field}"
            )

    if message["task_type"] not in (
        "document-extraction",
        "text-extraction",
        "text_extraction",
    ):
        raise ValueError(
            f"Unsupported task_type: {message['task_type']}"
        )

    if message["file_type"] != "document":
        raise ValueError(
            f"Unsupported file_type: {message['file_type']}"
        )

    if message["source_processing_job_id"] is not None:
        raise ValueError(
            "Document extraction must be a primary processing job"
        )

    extension = os.path.splitext(
        message["file_name"]
    )[1].lower()

    if extension not in text_extractor_enhanced.SUPPORTED_EXTENSIONS:
        raise ValueError(
            f"Unsupported document format: {extension}"
        )


# ---------------------------------------------------------------------------
# Elasticsearch result document
# ---------------------------------------------------------------------------

def build_result_document(
    message: Dict[str, Any],
    page: Dict[str, Any],
    detected_language: Optional[str],
) -> Dict[str, Any]:
    """Build a standard page-level document result."""

    return {
        "workspace_id": message["workspace_id"],
        "file_id": message["file_id"],
        "file_name": message["file_name"],
        "file_path": message["file_path"],
        "file_type": message["file_type"],
        "processing_job_id": message["processing_job_id"],
        "agent_id": message["agent_id"],
        "task_type": "document-extraction",
        "created_at": datetime.now(timezone.utc).isoformat().replace(
            "+00:00", "Z"
        ),
        "selected_language": message["selected_language"],
        "detected_language": detected_language,
        "result": {
            "text": page["text"],
            "page": page["page"],
        },
    }



# ---------------------------------------------------------------------------
# Document worker
# ---------------------------------------------------------------------------

class DocumentWorker:

    def __init__(self, pg_config, es_config, es_client, rabbit_config):
        self.pg_config = pg_config
        self.es_client = es_client
        self.result_index = es_config["index"]
        self.rabbit_config = rabbit_config

        self.max_requeues = rabbit_config["retry_attempts"]
        self.requeues = {}

    def validate_job(self, job, message):
        """Verify that the message matches the registered job."""

        if job is None:
            raise ValueError("Processing job does not exist")

        expected = {
            "fileId": message["file_id"],
            "agentId": message["agent_id"],
            "workspaceId": message["workspace_id"],
            "fileName": message["file_name"],
            "filePath": message["file_path"],
            "parentJobId": message["source_processing_job_id"],
            "queueName": self.rabbit_config["queue"],
            "task_code": "document-extraction",
        }

        for field, value in expected.items():
            if job[field] != value:
                raise ValueError(
                    f"Job identity mismatch: {field}"
                )

        if job["isDeleted"]:
            raise ValueError("Document has been deleted")

        if job["fileType"].lower() != message["file_type"]:
            raise ValueError("Document file type mismatch")

        
    # -----------------------------------------------------------------------
    # Document processing pipeline
    # -----------------------------------------------------------------------

    def process_document(self, message):
        """Download, extract, index and dispatch document content."""

        job_id = message["processing_job_id"]
        file_id = message["file_id"]
        workspace_id = message["workspace_id"]

        # Retrieve parent document information
        parent_info = database.get_parent_file_info(
            self.pg_config,
            file_id,
            workspace_id,
        )

        # Retrieve default image agents
        image_agents = database.get_default_image_agents(
            self.pg_config
        )

        logger.info(
            "Found %d default image agents",
            len(image_agents),
        )

        # Prepare the MinIO object path
        object_name = message["file_path"]

        for prefix in (
            f"s3://{config.S3_BUCKET}/",
            f"{config.S3_BUCKET}/",
        ):
            if object_name.startswith(prefix):
                object_name = object_name[len(prefix):]
                break

        object_name = object_name.lstrip("/")

        if not object_name:
            raise ValueError("Missing MinIO object path")

        minio_client = image_extractor.get_minio_client()

        os.makedirs(config.TEMP_DIRECTORY, exist_ok=True)

        # Temporary files are automatically removed
        with tempfile.TemporaryDirectory(
            prefix="document-",
            dir=config.TEMP_DIRECTORY,
        ) as temp_dir:

            extension = os.path.splitext(
                message["file_name"]
            )[1].lower()

            local_path = os.path.join(
                temp_dir,
                f"source{extension}",
            )

            # Download the original document once
            minio_client.fget_object(
                config.S3_BUCKET,
                object_name,
                local_path,
            )

            logger.info(
                "Downloaded document %s",
                message["file_name"],
            )

            # Convert legacy Office formats once
            local_path = image_extractor.convert_to_modern_format(
                local_path
            )

            # Extract native document text
            text_result = text_extractor_enhanced.execute(
                local_path
            )

            detected_language = text_result["language"]

            if detected_language == "unknown":
                detected_language = None

            # Index individual page results
            for page in text_result["pages"]:

                if not page["text"].strip():
                    continue

                document = build_result_document(
                    message,
                    page,
                    detected_language,
                )

                doc_id = elasticsearch_utils.result_document_id(
                    job_id,
                    page["page"],
                )

                elasticsearch_utils.index_result_document(
                    self.es_client,
                    self.result_index,
                    doc_id,
                    document,
                )

            logger.info(
                "Extracted %d words from %d pages",
                text_result["word_count"],
                text_result["page_count"],
            )

            # Extract and upload embedded images
            image_result = image_extractor.execute(
                file_path=local_path,
                document_id=job_id,
                output_folder=os.path.join(temp_dir, "images"),
                workspace_id=workspace_id,
                uploader_id=parent_info["uploadedBy"],
            )

            image_count = image_result["image_count"]

            # Register images and dispatch their processing jobs
            for image in image_result["images"]:

                registered_image = database.register_extracted_image(
                    pg_config=self.pg_config,
                    parent_info=parent_info,
                    file_name=image["file_name"],
                    file_path=image["file_path"],
                    file_size=image["file_size"],
                    mime_type=image["mime_type"],
                    agents=image_agents,
                )

                publish_image_jobs(
                    self.rabbit_config,
                    registered_image,
                )

            logger.info(
                "Document extraction finished: %d words, %d images",
                text_result["word_count"],
                image_count,
            )

            self.es_client.indices.refresh(
                index=self.result_index
            )

            return {
                "detected_language": detected_language,
                "is_empty": text_result["is_empty"],
                "word_count": text_result["word_count"],
                "page_count": text_result["page_count"],
                "image_count": image_count,
            }
    
    # -----------------------------------------------------------------------
    # Message handling and job lifecycle
    # -----------------------------------------------------------------------

    def handle_message(self, body: bytes) -> str:
        """Process one RabbitMQ message."""

        message = parse_message(body)

        if message is None:
            return REJECT

        job_id = message.get("processing_job_id")

        # Validate the message
        try:
            validate_message(message)

        except ValueError as exc:
            logger.error(
                "Invalid document message: %s",
                exc,
            )
            return REJECT

        # Validate the registered job
        try:
            job = database.get_document_job(
                self.pg_config,
                job_id,
            )

            self.validate_job(job, message)

        except ValueError as exc:
            logger.error(
                "Job validation failed for %s: %s",
                job_id,
                exc,
            )
            return REJECT

        except database.DatabaseUnavailable as exc:
            return self._requeue(job_id, exc)

        except database.DatabaseStatementError as exc:
            logger.error(
                "Database statement failed: %s",
                exc,
            )
            return REJECT

        # Skip already completed jobs
        if job["status"] == "COMPLETED":
            logger.info(
                "Job %s already completed",
                job_id,
            )
            self.requeues.pop(job_id, None)
            return ACK

        # Do not automatically repeat a failed job
        if job["status"] == "FAILED":
            logger.warning(
                "Job %s already failed",
                job_id,
            )
            return REJECT

        try:
            logger.info(
                "=== DOCUMENT JOB START === job=%s file=%s",
                job_id,
                message["file_name"],
            )

            # Mark job as IN_PROGRESS
            updated = database.update_ai_processing_job_status(
                self.pg_config,
                job_id,
                "IN_PROGRESS",
            )

            if not updated:
                return REJECT

            # Execute the document processing pipeline
            outcome = self.process_document(message)

            # Mark job as COMPLETED
            updated = database.update_ai_processing_job_status(
                self.pg_config,
                job_id,
                "COMPLETED",
                is_empty=outcome["is_empty"],
                detected_language=outcome["detected_language"],
            )

            if not updated:
                return REJECT

            logger.info(
                "=== DOCUMENT JOB DONE === "
                "job=%s pages=%d words=%d images=%d",
                job_id,
                outcome["page_count"],
                outcome["word_count"],
                outcome["image_count"],
            )

            self.requeues.pop(job_id, None)

            return ACK

        except (
            database.DatabaseUnavailable,
            pika.exceptions.AMQPConnectionError,
            pika.exceptions.StreamLostError,
        ) as exc:
            return self._requeue(job_id, exc)

        except Exception as exc:
            logger.exception(
                "Document job %s failed: %s",
                job_id,
                exc,
            )

            try:
                database.update_ai_processing_job_status(
                    self.pg_config,
                    job_id,
                    "FAILED",
                    error_message=str(exc),
                )

            except database.DatabaseUnavailable as db_exc:
                return self._requeue(job_id, db_exc)

            except database.DatabaseStatementError as db_exc:
                logger.error(
                    "Cannot update failed job %s: %s",
                    job_id,
                    db_exc,
                )

            return REJECT
    

    def _requeue(self, job_id, exc):
        """Retry temporary PostgreSQL connection failures."""

        count = self.requeues.get(job_id, 0) + 1
        self.requeues[job_id] = count

        if count > self.max_requeues:
            logger.error(
                "Retry limit exceeded for job %s: %s",
                job_id,
                exc,
            )
            return REJECT

        logger.warning(
            "Requeueing job %s (%d/%d): %s",
            job_id,
            count,
            self.max_requeues,
            exc,
        )

        return REQUEUE
