"""
Summary job processing: one RabbitMQ message in, one outcome out.

Stages (Wiki steps 2 to 4):
  1. parse and validate the 11-field message
  2. load the job row; skip jobs that are already COMPLETED
  3. check the job belongs to the message's file and points at the source job
  4. AiProcessingJob -> IN_PROGRESS
  5. load and check the source job (same file, COMPLETED), then its documents
  6. build the source text in reading order and find its language
  7. summarise (long text: parts, then a bounded reduction, then one merge)
  8. write one standard result document with result.text
  9. AiProcessingJob -> COMPLETED (isEmpty), acknowledge
A message that fails validation, or that names a job which does not match its
file and source, is rejected without touching any job row. Once the job identity
is verified, failures write FAILED with the error message and reject the
message. Only an unreachable PostgreSQL sends the message back to the queue, and
only a bounded number of times per job.
"""

import json
import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from modules import database, elasticsearch_utils, prompts
from modules.rabbitmq_utils import ACK, REJECT, REQUEUE, parse_message
from modules.vllm_client import VllmChatClient

logger = logging.getLogger(__name__)

# The application's file-processing envelope (src/lib/ai-processing/publish-job.ts).
MESSAGE_FIELDS = (
    "workspace_id", "file_id", "file_name", "file_path", "file_type", "mime_type",
    "processing_job_id", "agent_id", "task_type", "selected_language", "source_processing_job_id",
)
NULLABLE_FIELDS = ("selected_language",)
SUPPORTED_FILE_TYPES = ("audio", "document", "image")
# Wiki task types whose result.text can be summarised. Anything else (entity
# extraction, another summary, ...) is not source content for this worker.
SOURCE_TASK_TYPES = (
    "asr",
    "ocr",
    "captioning",
    "image_captioning",
    "document-extraction",
    "text_extraction",
    "translation",
)
# BCP 47 shape (language, optional subtags) for selected_language and detection replies.
LANGUAGE_TAG = re.compile(r"[A-Za-z]{2,3}(?:-[A-Za-z0-9]{2,8})*")
LANGUAGE_SAMPLE_CHARS = 1200
# How many times oversized partial summaries may be summarised again before giving up.
MAX_REDUCTION_ROUNDS = 2
# Separate output budget for both translations.
TRANSLATION_MAX_TOKENS = 4096

def validate_message(message: Dict[str, Any]) -> None:
    """Enforce the exact 11-field contract; raise ValueError when the message is not usable."""
    missing = [field for field in MESSAGE_FIELDS if field not in message]
    unexpected = sorted(set(message) - set(MESSAGE_FIELDS))
    if missing or unexpected:
        raise ValueError(f"Message does not follow the 11-field contract (missing: {missing}, unexpected: {unexpected})")
    for field in MESSAGE_FIELDS:
        value = message[field]
        if value is None and field in NULLABLE_FIELDS:
            continue
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Message field {field!r} must be a non-empty string")
    if message["task_type"] != "summary":
        raise ValueError(f"Summary worker requires task_type 'summary', got {message['task_type']!r}")
    if message["file_type"] not in SUPPORTED_FILE_TYPES:
        raise ValueError(f"Unsupported file_type {message['file_type']!r}; expected one of {', '.join(SUPPORTED_FILE_TYPES)}")
    language = message["selected_language"]
    if language is not None:
        # Output-language task: a BCP 47 tag or null; 'auto' is only valid for input languages.
        if language.strip().lower() == "auto" or normalize_language_tag(language) is None:
            raise ValueError(f"selected_language {language!r} is not a BCP 47 output language tag")
    if message["source_processing_job_id"] == message["processing_job_id"]:
        raise ValueError("source_processing_job_id must reference a different job than processing_job_id")


def _clock(seconds: Any) -> str:
    total = int(seconds)
    return f"{total // 3600:02d}:{total % 3600 // 60:02d}:{total % 60:02d}"


def format_source_text(documents: List[Dict[str, Any]]) -> Tuple[str, Optional[str]]:
    """
    Join the documents' result.text in the given (reading) order, keeping the
    metadata the source worker recorded: ASR timestamps and speaker labels, and
    document page numbers. Nothing is invented when a field is absent.

    Returns the text and the first detected_language found, or None.
    """
    lines: List[str] = []
    detected: Optional[str] = None
    current_page = None
    for doc in documents:
        result = doc.get("result") or {}
        text = result.get("text")
        if not isinstance(text, str) or not text.strip():
            continue
        page = result.get("page")
        if isinstance(page, int) and page != current_page:
            lines.append(f"[Page {page}]")
            current_page = page
        prefix = ""
        if isinstance(result.get("start_time"), (int, float)):
            end = result.get("end_time")
            prefix = f"[{_clock(result['start_time'])}" + (f"-{_clock(end)}] " if isinstance(end, (int, float)) else "] ")
        if isinstance(result.get("speaker"), str) and result["speaker"].strip():
            prefix += f"{result['speaker'].strip()}: "
        lines.append(prefix + text.strip())
        language = doc.get("detected_language")
        if detected is None and isinstance(language, str) and language.strip():
            detected = language.strip()
    return "\n".join(lines), detected


def split_text(text: str, max_chars: int) -> List[str]:
    """Split into parts of at most max_chars, preferring line, then sentence, boundaries."""
    if len(text) <= max_chars:
        return [text]
    pieces: List[str] = []
    for line in (l for l in text.split("\n") if l.strip()):
        for sentence in re.split(r"(?<=[.!?؟。])\s+", line) if len(line) > max_chars else [line]:
            while len(sentence) > max_chars:  # a single run longer than the limit: cut it
                pieces.append(sentence[:max_chars])
                sentence = sentence[max_chars:]
            if sentence.strip():
                pieces.append(sentence.strip())
    parts: List[str] = []
    current = ""
    for piece in pieces:
        if current and len(current) + 1 + len(piece) > max_chars:
            parts.append(current)
            current = piece
        else:
            current = f"{current}\n{piece}" if current else piece
    if current:
        parts.append(current)
    return parts


def normalize_language_tag(value: Optional[str]) -> Optional[str]:
    """
    Canonical BCP 47 casing, as the application's normalizeLanguage does for the
    saved selection: language lower-case, 4-letter script Title-case, 2-letter or
    3-digit region upper-case ('pt-br' -> 'pt-BR', 'zh-hant' -> 'zh-Hant').
    Anything that is not a single tag (e.g. 'English') gives None.
    """
    candidate = (value or "").strip().strip(".,;:'\"`")
    if not LANGUAGE_TAG.fullmatch(candidate):
        return None
    subtags = candidate.split("-")
    canonical = [subtags[0].lower()]
    for subtag in subtags[1:]:
        if len(subtag) == 4 and subtag.isalpha():
            canonical.append(subtag.title())
        elif (len(subtag) == 2 and subtag.isalpha()) or (len(subtag) == 3 and subtag.isdigit()):
            canonical.append(subtag.upper())
        else:
            canonical.append(subtag.lower())
    return "-".join(canonical)


class SummaryWorker:
    def __init__(self, pg_config: Dict[str, Any], es_config: Dict[str, Any], es_client: Any,
                 vllm_client: VllmChatClient, max_input_chars: int, max_requeues: int = 30):
        self.pg_config = pg_config
        self.es_client = es_client
        self.result_index = es_config["index"]
        self.source_index = es_config["source_index"]
        self.vllm = vllm_client
        self.max_input_chars = max_input_chars
        # Requeues per job while PostgreSQL is unreachable, so an outage cannot
        # redeliver the same message forever. Shares the connection-retry budget.
        self.max_requeues = max_requeues
        self.requeues: Dict[str, int] = {}

    # ------------------------------------------------------------------ message
    def handle_message(self, body: bytes) -> str:
        """Process one delivery and return ACK, REJECT or REQUEUE for the consumer."""
        message = parse_message(body)
        if message is None:
            return REJECT
        job_id = message.get("processing_job_id")
        try:
            validate_message(message)
        except ValueError as exc:
            logger.error("Rejecting message for job %s without changing it: %s", job_id, exc)
            return REJECT
        try:
            logger.info("=== SUMMARY JOB START === job=%s source_job=%s file_type=%s selected_language=%s",
                        job_id, message["source_processing_job_id"], message["file_type"], message["selected_language"])
            # Identity first: a job that is unknown, or that does not belong to this
            # file and source, is never written to and never acknowledged as done.
            job = database.get_ai_processing_job(self.pg_config, job_id)
            if job is None:
                logger.error("No AiProcessingJob row for job %s; rejecting the message", job_id)
                return REJECT
            if (
                job["fileId"] != message["file_id"]
                or job["workspaceId"] != message["workspace_id"]
                or job["parentJobId"] != message["source_processing_job_id"]
            ):
                logger.error("Job %s does not match the message (fileId %r vs %r, parentJobId %r vs %r); rejecting without changes",
                             job_id, job["fileId"], message["file_id"], job["parentJobId"], message["source_processing_job_id"])
                return REJECT
            if job["status"] == "COMPLETED":
                # Redelivery of a finished job (for example after a lost ack): keep the stored result.
                logger.info("Job %s is already COMPLETED; acknowledging without regenerating", job_id)
                return ACK

            if not database.update_ai_processing_job_status(self.pg_config, job_id, "IN_PROGRESS"):
                logger.error("Job %s disappeared before IN_PROGRESS could be written; rejecting the message", job_id)
                return REJECT
            outcome = self.summarize_job(message)
            if not database.update_ai_processing_job_status(self.pg_config, job_id, "COMPLETED",
                                                            is_empty=outcome["is_empty"],
                                                            detected_language=outcome["detected_language"]):
                logger.error("Job %s disappeared before COMPLETED could be written; not acknowledging", job_id)
                return REJECT
            logger.info("=== SUMMARY JOB DONE === job=%s empty=%s summary_chars=%d parts=%d",
                        job_id, outcome["is_empty"], len(outcome["summary"]), outcome["parts"])
            self.requeues.pop(job_id, None)
            return ACK
        except database.DatabaseUnavailable as exc:
            return self._requeue(job_id, exc)
        except database.DatabaseStatementError as exc:
            logger.error("PostgreSQL rejected a statement for job %s: %s. Rejecting the message; operator action needed", job_id, exc)
            return REJECT
        except Exception as exc:
            logger.error("Summary job %s failed: %s", job_id, exc, exc_info=True)
            try:
                database.update_ai_processing_job_status(self.pg_config, job_id, "FAILED", error_message=str(exc))
            except database.DatabaseUnavailable as db_exc:
                return self._requeue(job_id, db_exc)
            except database.DatabaseStatementError as db_exc:
                logger.error("PostgreSQL rejected the FAILED update for job %s: %s", job_id, db_exc)
            return REJECT

    def _requeue(self, job_id: str, exc: Exception) -> str:
        """Requeue while PostgreSQL is down, but give up after max_requeues deliveries of the same job."""
        count = self.requeues.get(job_id, 0) + 1
        self.requeues[job_id] = count
        if count > self.max_requeues:
            logger.error("PostgreSQL still unavailable after %d requeues of job %s (%s); rejecting the message", count - 1, job_id, exc)
            return REJECT
        logger.error("PostgreSQL unavailable (%s); requeueing job %s (%d/%d)", exc, job_id, count, self.max_requeues)
        return REQUEUE

    # ------------------------------------------------------------------ pipeline
    def get_image_content(
        self,
        message: Dict[str, Any]
    ) -> Tuple[str, Optional[str]]:

        sources = database.get_image_source_jobs(
            self.pg_config,
            message["workspace_id"],
            message["file_id"]
        )

        if not sources:
            raise RuntimeError("No image source jobs found")

        sections = []
        detected_language = None

        for source in sources:

            if source["status"] != "COMPLETED":
                raise RuntimeError(
                    f"Image source {source['id']} "
                    "is not COMPLETED"
                )

            if source["isEmpty"] is True:
                continue

            documents = elasticsearch_utils.fetch_source_documents(
                self.es_client,
                self.source_index,
                message["workspace_id"],
                message["file_id"],
                source["id"]
            )

            is_ocr = source["taskCode"] == "ocr"

            allowed_types = (
                ("ocr",)
                if is_ocr
                else ("captioning", "image_captioning")
            )

            if any(
                doc.get("task_type") not in allowed_types
                for doc in documents
            ):
                raise RuntimeError(
                    "Unexpected image source task type"
                )

            text, language = format_source_text(documents)

            if not text.strip():
                raise RuntimeError(
                    f"No content found for source {source['id']}"
                )

            label = (
                "EXTRACTED TEXT (OCR)"
                if is_ocr
                else "VISUAL DESCRIPTION (CAPTIONING)"
            )

            sections.append(f"{label}:\n{text}")

            if detected_language is None:
                detected_language = language

            logger.info(
                "Image source: %s | job=%s | characters=%d",
                label,
                source["id"],
                len(text)
            )

        # Place extracted OCR text last so that explicit
        # written evidence is not diluted by visual descriptions.
        return "\n\n".join(reversed(sections)), detected_language

    def summarize_job(self, message: Dict[str, Any]) -> Dict[str, Any]:
        source_job_id = message["source_processing_job_id"]
        source_job = database.get_ai_processing_job(self.pg_config, source_job_id)
        if source_job is None:
            raise RuntimeError(f"Source job {source_job_id} does not exist")
        if (
            source_job["fileId"] != message["file_id"]
            or source_job["workspaceId"] != message["workspace_id"]
        ):
            raise RuntimeError(f"Source job {source_job_id} belongs to file {source_job['fileId']!r}, not {message['file_id']!r}")
        if source_job["status"] != "COMPLETED":
            raise RuntimeError(f"Source job {source_job_id} has status {source_job['status']}; only COMPLETED sources are summarised")
        if (
            message["file_type"] != "image"
            and source_job["isEmpty"] is True
        ):
            logger.info("Source job %s completed without content; completing the summary job as empty", source_job_id)
            return {"is_empty": True, "summary": "", "detected_language": None, "parts": 0}

        if message["file_type"] == "image":

            text, source_language = self.get_image_content(
                message
            )

            if not text.strip():
                return {
                    "is_empty": True,
                    "summary": "",
                    "detected_language": None,
                    "parts": 0,
                }

        else:

            documents = elasticsearch_utils.fetch_source_documents(
                self.es_client,
                self.source_index,
                message["workspace_id"],
                message["file_id"],
                source_job_id
            )

            foreign = sorted(
                {str(doc.get("task_type")) for doc in documents}
                - set(SOURCE_TASK_TYPES)
            )

            if foreign:
                raise RuntimeError(
                    f"Unsupported source task types: {foreign}"
                )

            text, source_language = format_source_text(documents)

            if not text.strip():
                raise RuntimeError(
                    f"No source content found for source job {source_job_id}"
                )
        detected_language = normalize_language_tag(source_language)

        if detected_language in (None, "und", "mul"):
            detected_language = self.detect_language(text)

        # Always summarize in the original source language.
        output_language = (
            detected_language
            if detected_language not in (None, "und", "mul")
            else None
        )

        logger.info(
            "Source text: %d characters; detected_language=%s; output_language=%s",
            len(text), detected_language, output_language
        )

        summary, parts = self.summarize_text(text, message["file_type"], output_language)
        
        # Generate both translations in one model request.
        translations = self.translate_summary(summary, output_language)

        document = build_result_document(
            message, translations, detected_language
        )

        elasticsearch_utils.index_result_document(
            self.es_client, self.result_index, elasticsearch_utils.result_document_id(message["processing_job_id"]), document)
        return {"is_empty": False, "summary": summary, "detected_language": detected_language, "parts": parts}

    def translate_summary(
        self,
        summary: str,
        source_language: Optional[str]
    ) -> dict:
        """Generate and validate English and Arabic summaries."""

        logger.info("Generating bilingual summary translations")

        required_fields = {"text_en", "text_ar"}
        max_attempts = 3

        for attempt in range(1, max_attempts + 1):
            user_prompt = prompts.build_translation_prompt(summary)

            if attempt > 1:
                user_prompt += (
                    "\n\nThe previous response was not valid JSON. "
                    "Return exactly one valid JSON object containing "
                    "text_en and text_ar. Ensure all quotes, "
                    "backslashes and line breaks are correctly escaped."
                )

            try:
                response = self.vllm.chat(
                    prompts.TRANSLATION_SYSTEM_PROMPT,
                    user_prompt,
                    max_tokens=TRANSLATION_MAX_TOKENS
                ).strip()

                # Remove optional Markdown JSON fences.
                fenced = re.fullmatch(
                    r"```(?:json)?\s*(.*?)\s*```",
                    response,
                    flags=re.DOTALL | re.IGNORECASE
                )

                if fenced:
                    response = fenced.group(1).strip()

                # Parse and validate the response.
                translations = json.loads(response)

                if (
                    not isinstance(translations, dict)
                    or set(translations) != required_fields
                ):
                    raise ValueError(
                        "Translation response must contain "
                        "text_en and text_ar"
                    )

                for field in required_fields:
                    value = translations[field]

                    if not isinstance(value, str) or not value.strip():
                        raise ValueError(
                            f"Missing or empty translation: {field}"
                        )

                    translations[field] = value.strip()

            except ValueError as exc:
                logger.warning(
                    "Translation attempt %d/%d failed: %s",
                    attempt,
                    max_attempts,
                    exc
                )

                if attempt == max_attempts:
                    raise ValueError(
                        "Bilingual translation failed after "
                        f"{max_attempts} attempts"
                    ) from exc

                continue

            # Preserve the original summary when it is already
            # in one of the required output languages.
            source_lang = (
                source_language or ""
            ).split("-")[0].lower()

            if source_lang == "en":
                translations["text_en"] = summary

            elif source_lang == "ar":
                translations["text_ar"] = summary

            logger.info(
                "Bilingual summary generated on attempt %d: "
                "English=%d chars, Arabic=%d chars",
                attempt,
                len(translations["text_en"]),
                len(translations["text_ar"])
            )

            return translations
            
    def detect_language(self, text: str) -> Optional[str]:
        """Ask the model for the source language; None when it cannot be determined."""
        try:
            reply = self.vllm.chat(prompts.LANGUAGE_DETECTION_SYSTEM_PROMPT,
                                   prompts.build_language_detection_prompt(text[:LANGUAGE_SAMPLE_CHARS]), max_tokens=16)
        except Exception as exc:
            logger.warning("Language detection failed; detected_language will be null: %s", exc)
            return None
        tag = normalize_language_tag(reply)
        logger.info("Language detection: %s", tag or f"unrecognised reply ({len(reply)} characters)")
        return tag

    def summarize_text(self, text: str, file_type: str, selected_language: Optional[str]) -> Tuple[str, int]:
        """Summarise directly or process long content in bounded stages."""
        system_prompt = prompts.build_system_prompt(selected_language)
        parts = split_text(text, self.max_input_chars)

        # Short content: summarise directly.
        if len(parts) == 1:
            prompt = prompts.build_full_prompt(text, file_type, selected_language)
            return self.vllm.chat(system_prompt, prompt), 1

        # Long content: summarise each source part.
        logger.info("Source text split into %d parts", len(parts))
        partials = self._summarize_parts(
            parts, system_prompt, file_type, selected_language
        )

        # Merge partial summaries, reducing them first when necessary.
        previous_length = None

        for round_number in range(MAX_REDUCTION_ROUNDS + 1):
            combined = "\n\n".join(
                f"[Part {i}]\n{p}" for i, p in enumerate(partials, 1)
            )

            if len(combined) <= self.max_input_chars:
                prompt = prompts.build_combine_prompt(
                    combined, len(partials), file_type, selected_language
                )
                return self.vllm.chat(system_prompt, prompt), len(parts)

            if previous_length is not None and len(combined) >= previous_length:
                raise RuntimeError("Reduction did not shorten the partial summaries")

            if round_number == MAX_REDUCTION_ROUNDS:
                raise RuntimeError("Partial summaries exceed the input budget after reduction")

            previous_length = len(combined)
            logger.info("Reduction round %d", round_number + 1)

            partials = self._summarize_parts(
                split_text(combined, self.max_input_chars),
                system_prompt, file_type, selected_language,
                reduce=True
            )

    def _summarize_parts(self, parts: List[str], system_prompt: str,
                         file_type: str, selected_language: Optional[str],
                         reduce: bool = False) -> List[str]:
        """Summarise source chunks or compress intermediate summaries."""
        summaries = []

        for number, part in enumerate(parts, 1):
            if reduce:
                prompt = prompts.build_reduction_prompt(part, selected_language)
            else:
                prompt = prompts.build_part_prompt(
                    part, number, len(parts), file_type, selected_language
                )

            summary = self.vllm.chat(system_prompt, prompt)
            logger.info("Part %d/%d: %d -> %d characters",
                        number, len(parts), len(part), len(summary))
            summaries.append(summary)

        return summaries



def build_result_document(
    message: Dict[str, Any],
    translations: Dict[str, str],
    detected_language: Optional[str]
) -> Dict[str, Any]:
    """Build the standard Wiki result document."""
    return {
        "workspace_id": message["workspace_id"],
        "file_id": message["file_id"],
        "file_name": message["file_name"],
        "file_path": message["file_path"],
        "file_type": message["file_type"],
        "processing_job_id": message["processing_job_id"],
        "agent_id": message["agent_id"],
        "task_type": "summary",
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "selected_language": message["selected_language"],
        "detected_language": detected_language,
        "result": {
            "text_en": translations["text_en"],
            "text_ar": translations["text_ar"],
        },
    }

