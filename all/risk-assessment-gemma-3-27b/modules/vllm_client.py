"""Client for the OpenAI-compatible chat completions API."""

import logging
from typing import Any, Dict, Optional

import requests

logger = logging.getLogger(__name__)

class VllmChatClient:
    def __init__(self, base_url: str, model: str, timeout: int, temperature: float, max_tokens: int):
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout = timeout
        self.temperature = temperature
        self.max_tokens = max_tokens

    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "VllmChatClient":
        return cls(
            config["base_url"], config["model"],
            config["timeout"], config["temperature"],
            config["max_tokens"]
        )

    def check_model(self) -> Optional[int]:
        """Startup check: the configured model id must be served. Returns its max_model_len when reported."""
        response = requests.get(f"{self.base_url}/models", timeout=min(self.timeout, 30))
        response.raise_for_status()
        models = [m for m in response.json().get("data", []) if isinstance(m, dict)]
        entry = next((m for m in models if m.get("id") == self.model), None)
        if entry is None:
            raise RuntimeError(f"vLLM model {self.model!r} is not served by {self.base_url} (served: {[m.get('id') for m in models]})")
        max_model_len = entry.get("max_model_len")
        logger.info("vLLM model %r is available at %s (max_model_len=%s)", self.model, self.base_url, max_model_len)
        return max_model_len if isinstance(max_model_len, int) else None

    def chat(self, system_prompt: str, user_prompt: str, max_tokens: Optional[int] = None) -> str:
        """One chat completion; returns the cleaned, non-empty assistant text."""
        payload = {
            "model": self.model,
            "stream": False,
            "temperature": self.temperature,
            "max_tokens": max_tokens or self.max_tokens,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        response = requests.post(f"{self.base_url}/chat/completions", json=payload, timeout=self.timeout)
        response.raise_for_status()
        data = response.json()

        try:
            choice = data["choices"][0]
            content = choice["message"]["content"]

        except (KeyError, IndexError, TypeError) as exc:
            raise ValueError(f"vLLM returned an unexpected response shape: {exc}") from exc
        if choice.get("finish_reason") == "length":
            raise ValueError("vLLM output was cut off at MAX_OUTPUT_TOKENS; raise MAX_OUTPUT_TOKENS or lower MAX_INPUT_CHARS")
        text = (content or "").strip()
        if not text:
            raise ValueError("vLLM returned an empty reply")
        usage = data.get("usage") or {}
        logger.debug("vLLM reply: %d characters (prompt_tokens=%s completion_tokens=%s)",
                     len(text), usage.get("prompt_tokens"), usage.get("completion_tokens"))
        return text
