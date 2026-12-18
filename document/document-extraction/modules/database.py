"""
PostgreSQL: the AiProcessingJob lifecycle (Wiki step 3).

The worker reads job rows to validate a message and updates status, startedAt,
completedAt, isEmpty, errorMessage and detectedLanguage. It never changes the
schema. Two kinds of failure are kept apart on purpose:

* ``DatabaseUnavailable`` - PostgreSQL cannot be reached (connection refused,
  dropped, timed out). Temporary: the caller requeues the message.
* ``DatabaseStatementError`` - PostgreSQL rejected the statement (missing
  column, permission denied, bad data). Permanent until an operator fixes it:
  the caller rejects the message instead of retrying forever.
* a ``False`` return / ``None`` row - the job id does not exist. The message is
  wrong and is rejected.
"""

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

import psycopg2
import psycopg2.extras
import hashlib

logger = logging.getLogger(__name__)

VALID_STATUSES = ("IN_PROGRESS", "COMPLETED", "FAILED")
# Columns the worker reads or writes. detectedLanguage comes from the
# application's 2026-11-25 language migrations.
REQUIRED_JOB_COLUMNS = (
    "id", "status", "fileId", "parentJobId", "startedAt", "completedAt", "updatedAt",
    "errorMessage", "isEmpty", "detectedLanguage",
)


class DatabaseUnavailable(RuntimeError):
    """PostgreSQL could not be reached (temporary)."""


class DatabaseStatementError(RuntimeError):
    """PostgreSQL rejected a statement (permanent: schema, permissions, data)."""


# psycopg2 raises OperationalError/InterfaceError for connectivity problems and
# other psycopg2.Error subclasses (ProgrammingError, DataError, ...) for statements.
TEMPORARY_ERRORS = (psycopg2.OperationalError, psycopg2.InterfaceError)


def _classify(exc: psycopg2.Error, what: str) -> RuntimeError:
    if isinstance(exc, TEMPORARY_ERRORS):
        return DatabaseUnavailable(f"{what}: {exc}")
    return DatabaseStatementError(f"{what}: {exc}")


def get_pg_connection(pg_config: Dict[str, Any]):
    """Open an autocommit connection; raise DatabaseUnavailable on failure."""
    try:
        connection = psycopg2.connect(
            host=pg_config["host"], port=pg_config["port"], dbname=pg_config["dbname"],
            user=pg_config["user"], password=pg_config["password"],
            sslmode=pg_config.get("sslmode", "prefer"), connect_timeout=10,
        )
    except psycopg2.Error as exc:
        raise DatabaseUnavailable(f"Cannot connect to PostgreSQL at {pg_config['host']}:{pg_config['port']}: {exc}") from exc
    connection.autocommit = True
    return connection


def check_job_table(pg_config: Dict[str, Any]) -> List[str]:
    """Startup check: return the REQUIRED_JOB_COLUMNS missing from AiProcessingJob."""
    connection = get_pg_connection(pg_config)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = %s",
                ("AiProcessingJob",),
            )
            present = {row[0] for row in cursor.fetchall()}
    except psycopg2.Error as exc:
        raise _classify(exc, "Cannot inspect the AiProcessingJob table") from exc
    finally:
        connection.close()
    missing = [column for column in REQUIRED_JOB_COLUMNS if column not in present]
    if missing:
        logger.error("AiProcessingJob is missing column(s) %s; apply the application migrations first", ", ".join(missing))
    else:
        logger.info("PostgreSQL connection verified; AiProcessingJob has the %d required columns", len(REQUIRED_JOB_COLUMNS))
    return missing


def get_ai_processing_job(pg_config: Dict[str, Any], job_id: str) -> Optional[Dict[str, Any]]:
    """Return the job row fields the worker validates against, or None when the id is unknown."""
    connection = get_pg_connection(pg_config)
    try:
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(
                'SELECT id, status, "isEmpty", "fileId", "parentJobId" FROM "AiProcessingJob" WHERE id = %s',
                (job_id,),
            )
            row = cursor.fetchone()
    except psycopg2.Error as exc:
        raise _classify(exc, f"Cannot read AiProcessingJob {job_id}") from exc
    finally:
        connection.close()
    return dict(row) if row else None


def update_ai_processing_job_status(
    pg_config: Dict[str, Any],
    job_id: str,
    status: str,
    error_message: Optional[str] = None,
    is_empty: Optional[bool] = None,
    detected_language: Optional[str] = None,
) -> bool:
    """
    Write one lifecycle transition (same statements as the Mono-Agent worker):

    IN_PROGRESS: startedAt = now; completedAt, errorMessage, isEmpty cleared.
    COMPLETED:   completedAt = now, isEmpty, detectedLanguage; errorMessage cleared.
    FAILED:      completedAt = now, errorMessage; isEmpty cleared.

    Returns False when no row has this id.
    """
    if status not in VALID_STATUSES:
        raise ValueError(f"Unknown job status {status!r}")
    now = datetime.now()
    if status == "IN_PROGRESS":
        query = ('UPDATE "AiProcessingJob" SET status = %s, "startedAt" = %s, "completedAt" = NULL, '
                 '"updatedAt" = %s, "errorMessage" = NULL, "isEmpty" = NULL WHERE id = %s')
        params = (status, now, now, job_id)
    elif status == "COMPLETED":
        query = ('UPDATE "AiProcessingJob" SET status = %s, "completedAt" = %s, "updatedAt" = %s, '
                 '"errorMessage" = NULL, "isEmpty" = %s, "detectedLanguage" = %s WHERE id = %s')
        params = (status, now, now, is_empty, detected_language, job_id)
    else:
        query = ('UPDATE "AiProcessingJob" SET status = %s, "completedAt" = %s, "updatedAt" = %s, '
                 '"errorMessage" = %s, "isEmpty" = NULL WHERE id = %s')
        params = (status, now, now, (error_message or "")[:4000], job_id)

    connection = get_pg_connection(pg_config)
    try:
        with connection.cursor() as cursor:
            cursor.execute(query, params)
            updated = cursor.rowcount > 0
    except psycopg2.Error as exc:
        raise _classify(exc, f"Cannot update AiProcessingJob {job_id} to {status}") from exc
    finally:
        connection.close()
    if updated:
        logger.info("AiProcessingJob %s -> %s (isEmpty=%s)", job_id, status, is_empty)
    else:
        logger.warning("No AiProcessingJob row with id=%s", job_id)
    return updated


# ---------------------------------------------------------------------------
# Document and extracted image operations
# ---------------------------------------------------------------------------

def get_parent_file_info(pg_config, file_id, workspace_id):
    """Retrieve the parent document information."""

    connection = get_pg_connection(pg_config)

    try:
        with connection.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        ) as cursor:
            cursor.execute("""
                SELECT
                    id,
                    "fileName",
                    "uploadedBy",
                    "workspaceId",
                    "uploadedAt",
                    origin
                FROM public."FileUpload"
                WHERE id = %s
                  AND "workspaceId" = %s
                  AND "isDeleted" = false
            """, (file_id, workspace_id))

            row = cursor.fetchone()

            if not row:
                raise ValueError(
                    f"Parent document not found: {file_id}"
                )

            return dict(row)

    except psycopg2.Error as exc:
        raise _classify(exc, "Cannot retrieve parent document") from exc

    finally:
        connection.close()


def get_default_image_agents(pg_config):
    """Retrieve enabled default OCR and captioning agents."""

    connection = get_pg_connection(pg_config)

    try:
        with connection.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        ) as cursor:
            cursor.execute("""
                SELECT
                    a.id AS agent_id,
                    a.name AS agent_name,
                    a."queueName" AS queue_name,
                    a."taskTypeId" AS task_type_id,
                    a.version AS agent_version,
                    a.model AS model_name,
                    t.code AS task_code
                FROM public."AiAgent" a
                JOIN public."TaskType" t
                    ON a."taskTypeId" = t.id
                JOIN public."FileTypeCatalog" f
                    ON a."fileTypeId" = f.id
                WHERE a.enabled = true
                AND a."isDefault" = true
                AND f.enabled = true
                AND f.code = 'IMAGE'
                AND t.code IN (
                    'ocr',
                    'captioning'
                )
                ORDER BY t.code, a.id
            """)

            return [dict(row) for row in cursor.fetchall()]

    except psycopg2.Error as exc:
        raise _classify(exc, "Cannot retrieve image agents") from exc

    finally:
        connection.close()


def register_extracted_image(
    pg_config,
    parent_info,
    file_name,
    file_path,
    file_size,
    mime_type,
    agents,
):
    """Register one extracted image and its processing jobs."""

    connection = get_pg_connection(pg_config)
    connection.autocommit = False

    image_key = (
        f"{parent_info['workspaceId']}:"
        f"{parent_info['id']}:"
        f"{file_path}"
    )

    image_id = "c" + hashlib.sha256(
        image_key.encode("utf-8")
    ).hexdigest()[:24]
    now = datetime.now()
    jobs = []

    try:
        with connection.cursor() as cursor:

            # Register the extracted image
            cursor.execute("""
                INSERT INTO public."FileUpload" (
                    id,
                    "fileName",
                    "filePath",
                    "fileSize",
                    "fileType",
                    "mimeType",
                    "uploadedAt",
                    "modifiedAt",
                    "uploadedBy",
                    "workspaceId",
                    "parentFileId",
                    origin
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (id) DO NOTHING
            """, (
                image_id,
                file_name,
                file_path,
                file_size,
                "IMAGE",
                mime_type,
                now,
                now,
                parent_info["uploadedBy"],
                parent_info["workspaceId"],
                parent_info["id"],
                parent_info["origin"],
            ))

            cursor.execute("""
                SELECT
                    "workspaceId",
                    "parentFileId",
                    "filePath",
                    "fileType",
                    "isDeleted"
                FROM public."FileUpload"
                WHERE id = %s
            """, (image_id,))

            existing_image = cursor.fetchone()

            expected_image = (
                parent_info["workspaceId"],
                parent_info["id"],
                file_path,
                "IMAGE",
                False,
            )

            if existing_image != expected_image:
                raise RuntimeError(
                    f"Image identity mismatch: {image_id}"
                )
                
            # Create one processing job per default image agent
            for agent in agents:
                job_key = f"{image_id}:{agent['agent_id']}"

                job_id = "c" + hashlib.sha256(
                    job_key.encode("utf-8")
                ).hexdigest()[:24]

                cursor.execute("""
                    INSERT INTO public."AiProcessingJob" (
                        id,
                        "fileId",
                        "agentId",
                        "taskTypeId",
                        "agentVersion",
                        "modelName",
                        "queueName",
                        "triggerType",
                        status,
                        "isAutoDetectLanguage",
                        "createdAt",
                        "updatedAt"
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (id) DO NOTHING
                """, (
                    job_id,
                    image_id,
                    agent["agent_id"],
                    agent["task_type_id"],
                    agent["agent_version"],
                    agent["model_name"],
                    agent["queue_name"],
                    "FILE_UPLOAD",
                    "PENDING",
                    True,
                    now,
                    now,
                ))

                cursor.execute("""
                    SELECT status, "fileId", "agentId", "queueName", "taskTypeId"
                    FROM public."AiProcessingJob"
                    WHERE id = %s
                """, (job_id,))

                existing_job = cursor.fetchone()

                if existing_job is None:
                    raise RuntimeError(
                        f"Image job not found: {job_id}"
                    )

                status, existing_file, existing_agent, existing_queue, existing_task = existing_job

                if (
                    existing_file != image_id
                    or existing_agent != agent["agent_id"]
                    or existing_queue != agent["queue_name"]
                    or existing_task != agent["task_type_id"]
                ):
                    raise RuntimeError(
                        f"Image job identity mismatch: {job_id}"
                    )

                if status == "PENDING":
                    jobs.append({
                        "processing_job_id": job_id,
                        **agent,
                    })
                else:
                    logger.info(
                        "Skipping image job %s with status %s",
                        job_id,
                        status,
                    )

        connection.commit()

        logger.info(
            "Registered extracted image %s with %d processing jobs",
            image_id,
            len(jobs),
        )

        return {
            "file_id": image_id,
            "file_name": file_name,
            "file_path": file_path,
            "file_type": "IMAGE",
            "mime_type": mime_type,
            "workspace_id": parent_info["workspaceId"],
            "jobs": jobs,
        }

    except psycopg2.Error as exc:
        connection.rollback()
        raise _classify(
            exc,
            "Cannot register extracted image",
        ) from exc

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

def get_document_job(pg_config, job_id):
    """Retrieve a document job and its associated file information."""

    connection = get_pg_connection(pg_config)

    try:
        with connection.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        ) as cursor:
            cursor.execute("""
                SELECT
                    j.id,
                    j.status,
                    j."fileId",
                    j."parentJobId",
                    j."agentId",
                    j."queueName",
                    j."isEmpty",
                    f."fileName",
                    f."filePath",
                    f."fileType",
                    f."workspaceId",
                    f."uploadedBy",
                    f."isDeleted",
                    t.code AS task_code
                FROM public."AiProcessingJob" j
                JOIN public."FileUpload" f
                    ON j."fileId" = f.id
                LEFT JOIN public."TaskType" t
                    ON j."taskTypeId" = t.id
                WHERE j.id = %s
            """, (job_id,))

            row = cursor.fetchone()

            return dict(row) if row else None

    except psycopg2.Error as exc:
        raise _classify(
            exc,
            f"Cannot retrieve document job {job_id}",
        ) from exc

    finally:
        connection.close()
