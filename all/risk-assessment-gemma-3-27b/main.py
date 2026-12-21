#!/usr/bin/env python3
"""
Risk Assessment Worker (Gemma 3 27B via MLX)

Consumes the 'risk-assessment-gemma-3-27b' queue.
Reads extracted source content from Elasticsearch,
performs risk assessment and writes structured results
following the Wiki standard.

Usage: python main.py
"""

import logging
import signal
import sys
import threading

from modules import config, database, elasticsearch_utils, prompts
from modules.processing import RiskWorker
from modules.rabbitmq_utils import consume_messages
from modules.vllm_client import VllmChatClient

logger = logging.getLogger(__name__)

def main() -> None:
    config.setup_logging()
    logger.info("=== RISK ASSESSMENT WORKER STARTING === (env file: %s)", config.LOADED_ENV_FILE or "none")
    errors = config.configuration_errors()
    if errors:
        logger.critical("Invalid configuration: %s. Exiting.", "; ".join(errors))
        sys.exit(1)

    rabbit_cfg, pg_cfg, es_cfg, vllm_cfg = (config.get_rabbitmq_config(), config.get_pg_config(),
                                            config.get_elasticsearch_config(), config.get_vllm_config())
    logger.info("RabbitMQ      : %s:%s queue=%s", rabbit_cfg["host"], rabbit_cfg["port"], rabbit_cfg["queue"])
    logger.info("PostgreSQL    : %s:%s/%s", pg_cfg["host"], pg_cfg["port"], pg_cfg["dbname"])
    logger.info("Elasticsearch : %s result_index=%s source_index=%s", es_cfg["endpoint"], es_cfg["index"], es_cfg["source_index"])
    logger.info(
        "Model API: %s model=%s temperature=%s max_tokens=%s max_input_chars=%s",
        vllm_cfg["base_url"], vllm_cfg["model"],
        vllm_cfg["temperature"], vllm_cfg["max_tokens"],
        config.MAX_INPUT_CHARS
    )

    try:
        # Validate the external assessment prompt.
        system_prompt = prompts.build_system_prompt()

        logger.info(
            "Risk assessment prompt loaded: %d characters",
            len(system_prompt)
        )

        # Dependency checks: fail fast with a clear message instead of failing every job.
        missing_columns = database.check_job_table(pg_cfg)
        if missing_columns:
            raise RuntimeError(f"AiProcessingJob lacks column(s) {', '.join(missing_columns)}; "
                               "apply the application's 2026-11-25 language migrations first")
        es_client = elasticsearch_utils.get_elasticsearch_client(es_cfg)
        elasticsearch_utils.ensure_result_index(es_client, es_cfg["index"], es_cfg["create_index"])
        if es_cfg["source_index"] != es_cfg["index"] and not es_client.indices.exists(index=es_cfg["source_index"]):
            logger.warning("Source index %r does not exist yet; jobs will fail until source results are written", es_cfg["source_index"])
        vllm_client = VllmChatClient.from_config(vllm_cfg)
        max_model_len = vllm_client.check_model()
        # Context budget: input characters at a conservative 2 characters per token
        # (Arabic and other non-Latin scripts tokenise densely) plus the prompt and the output.
        prompt_tokens = len(system_prompt) // 2 + 512

        needed_tokens = (
            config.MAX_INPUT_CHARS // 2
            + prompt_tokens
            + vllm_cfg["max_tokens"]
        )
        if max_model_len is None:
            logger.warning("vLLM did not report max_model_len; confirm that about %d tokens fit the served context", needed_tokens)
        elif needed_tokens > max_model_len:
            raise RuntimeError(f"MAX_INPUT_CHARS={config.MAX_INPUT_CHARS} plus MAX_OUTPUT_TOKENS={vllm_cfg['max_tokens']} "
                               f"needs about {needed_tokens} tokens but the model is served with max_model_len={max_model_len}")
        else:
            logger.info("Context budget: about %d tokens per call within max_model_len=%d", needed_tokens, max_model_len)

        worker = RiskWorker(
            pg_cfg,
            es_cfg,
            es_client,
            vllm_client,
            config.MAX_INPUT_CHARS,
            rabbit_cfg["retry_attempts"]
        )

        # SIGTERM/SIGINT: finish the message in flight, then stop consuming.
        stop_event = threading.Event()

        def request_stop(signum, _frame):
            logger.info("Received signal %s; stopping after the current message", signum)
            stop_event.set()

        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)

        consume_messages(rabbit_cfg, worker.handle_message, stop_event)
        logger.info("Risk assessment worker stopped")
    except Exception as exc:
        logger.critical(
            "Risk assessment worker failed: %s. Exiting.",
            exc,
            exc_info=not isinstance(exc, RuntimeError)
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
