from __future__ import annotations

try:
    from worker.image.base import ImageGenerationRequest, ImageGenerationResult
except ModuleNotFoundError:
    from image.base import ImageGenerationRequest, ImageGenerationResult


class PromptOnlyImageBackend:
    name = "prompt_only"

    def generate(self, requests: list[ImageGenerationRequest]) -> tuple[list[ImageGenerationResult], list[str]]:
        return [], []


class MockImageBackend:
    name = "mock"

    def generate(self, requests: list[ImageGenerationRequest]) -> tuple[list[ImageGenerationResult], list[str]]:
        return (
            [
                ImageGenerationResult(
                    url=f"mock://image/{request.prompt_id}",
                    provider=self.name,
                    prompt_id=request.prompt_id,
                )
                for request in requests
            ],
            [],
        )
