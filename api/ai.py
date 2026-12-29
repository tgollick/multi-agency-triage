import os
from dataclasses import dataclass
from typing import Any

from api.models import PersonDetail


@dataclass(frozen=True)
class AIConfig:
    ai_provider: str | None = "mock"
    ai_base_url: str | None = None
    ai_model: str | None = None
    ai_api_key: str | None = None
    ai_timeout_seconds: float = 30.0


class AIServiceError(Exception):
    pass


def load_ai_settings(
    ai_provider: str | None = None,
    ai_base_url: str | None = None,
    ai_model: str | None = None,
    ai_api_key: str | None = None,
    ai_timeout_seconds: float | None = None,
) -> AIConfig:
    env_timeout = os.environ.get("AI_TIMEOUT_SECONDS")

    if env_timeout is None or float(env_timeout) <= 0:
        env_timeout = None
    else:
        env_timeout = float(env_timeout)

    ai_provider = (
        ai_provider if ai_provider is not None else os.environ.get("AI_PROVIDER")
    )
    ai_provider.strip().lower() if ai_provider is not None else None

    ai_base_url = (
        ai_base_url if ai_base_url is not None else os.environ.get("AI_BASE_URL")
    )
    ai_base_url = ai_base_url.strip().rstrip("/") if ai_base_url is not None else None

    ai_model = ai_model if ai_model is not None else os.environ.get("AI_MODEL")
    ai_api_key = ai_api_key if ai_api_key is not None else os.environ.get("AI_API_KEY")
    ai_timeout_seconds = (
        ai_timeout_seconds if ai_timeout_seconds is not None else env_timeout
    )

    if ai_provider == "openai_compatible":
        for value in (ai_model, ai_api_key, ai_base_url):
            if value is None:
                raise AIServiceError(
                    "Config needs to be correctly set when provider is openai_compatible"
                )
    elif ai_provider != "mock":
        raise AIServiceError(
            "Please sure the AI provider is set to either openai_compatible or mock"
        )

    if ai_timeout_seconds is None:
        return AIConfig(
            ai_provider=ai_provider,
            ai_base_url=ai_base_url,
            ai_model=ai_model,
            ai_api_key=ai_api_key,
        )
    else:
        return AIConfig(
            ai_provider=ai_provider,
            ai_base_url=ai_base_url,
            ai_model=ai_model,
            ai_api_key=ai_api_key,
            ai_timeout_seconds=ai_timeout_seconds,
        )


@dataclass(frozen=True)
class CompletionResult:
    raw_json: dict[str, Any]
    model_used: str
    latency_ms: float
    prompt_tokens: int | None
    completion_tokens: int | None


def _extract_redacted_markings(person: PersonDetail) -> list[str]:
    stack = [person.model_dump()]
    redacted_markings: set[str] = set()

    while len(stack) > 0:
        current = stack.pop()

        if isinstance(current, dict):
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)
        elif isinstance(current, str) and current.startswith("REDACTED: "):
            redacted_markings.add(current.removeprefix("REDACTED: "))

    return list(redacted_markings)
