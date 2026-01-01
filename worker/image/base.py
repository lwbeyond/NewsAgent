from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class ImageGenerationRequest:
    prompt_id: str
    prompt: str
    negative_prompt: str
    prompt_type: str = "meme"


@dataclass(frozen=True)
class ImageGenerationResult:
    url: str
    provider: str
    prompt_id: str

    def to_payload(self) -> dict[str, str]:
        return {
            "url": self.url,
            "provider": self.provider,
            "prompt_id": self.prompt_id,
        }


class ImageBackend(Protocol):
    name: str

    def generate(self, requests: list[ImageGenerationRequest]) -> tuple[list[ImageGenerationResult], list[str]]:
        ...
