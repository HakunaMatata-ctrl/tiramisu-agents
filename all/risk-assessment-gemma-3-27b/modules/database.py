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

logger = logging.getLogger(__name__)

VALID_STATUSES = ("IN_PROGRESS", "COMPLETED", "FAILED")
# Columns the worker reads or writes. detectedLanguage comes from the
# application's 2026-11-25 language migrations.
REQUIRED_JOB_COLUMNS = (
    "id",
    "status",
    "fileId",
    "parentJobId",
    "startedAt",
    "completedAt",
    "updatedAt",
    "errorMessage",
    "isEmpty",
    "detectedLanguage",
    "agentId",
    "queueName",
    "taskTypeId",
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

def get_ai_processing_job(
    pg_config: Dict[str, Any],
    job_id: str
) -> Optional[Dict[str, Any]]:
    """Read job identity, ownership and processing status."""
    connection = get_pg_connection(pg_config)

    try:
        with connection.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        ) as cursor:
            cursor.execute(
                '''
                SELECT
                    j.id,
                    j.status,
                    j."isEmpty",
                    j."fileId",
                    j."parentJobId",
                    j."agentId",
                    j."queueName",
                    j."taskTypeId",
                    f."workspaceId",
                    t.code AS "taskCode"
                FROM "AiProcessingJob" j
                JOIN "FileUpload" f
                    ON f.id = j."fileId"
                LEFT JOIN "TaskType" t
                    ON t.id = j."taskTypeId"
                WHERE j.id = %s
                ''',
                (job_id,),
            )
            row = cursor.fetchone()

    except psycopg2.Error as exc:
        raise _classify(
            exc, f"Cannot read AiProcessingJob {job_id}"
        ) from exc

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

def get_image_source_jobs(
    pg_config: Dict[str, Any],
    workspace_id: str,
    file_id: str,
) -> List[Dict[str, Any]]:
    """Return the latest OCR and captioning jobs for an image."""
    connection = get_pg_connection(pg_config)

    try:
        with connection.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        ) as cursor:
            cursor.execute(
                '''
                SELECT
                    j.id,
                    j.status,
                    j."isEmpty",
                    j."createdAt",
                    t.code AS "taskCode"
                FROM "AiProcessingJob" j
                JOIN "FileUpload" f
                    ON f.id = j."fileId"
                JOIN "TaskType" t
                    ON t.id = j."taskTypeId"
                WHERE j."fileId" = %s
                  AND f."workspaceId" = %s
                  AND f."isDeleted" = false
                  AND j."parentJobId" IS NULL
                  AND t.code IN (
                      'ocr',
                      'captioning',
                      'image_captioning'
                  )
                ORDER BY j."createdAt" DESC, j.id DESC
                ''',
                (file_id, workspace_id),
            )

            rows = cursor.fetchall()

    except psycopg2.Error as exc:
        raise _classify(
            exc, "Cannot retrieve image source jobs"
        ) from exc

    finally:
        connection.close()

    sources = {}

    for row in rows:
        family = (
            "ocr"
            if row["taskCode"] == "ocr"
            else "captioning"
        )

        if family not in sources:
            sources[family] = dict(row)

    return [
        sources[family]
        for family in ("ocr", "captioning")
        if family in sources
    ]