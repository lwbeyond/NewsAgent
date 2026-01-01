from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from worker.config import Config, load_config
from worker.retrieval.chroma_store import seed_chroma_collection
from worker.retrieval.local_rag import HashEmbeddingProvider, load_comment_examples


def load_dotenv_values(file_path: Path) -> dict[str, str]:
    if not file_path.exists():
        return {}

    values: dict[str, str] = {}
    for raw_line in file_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if (value.startswith('"') and value.endswith('"')) or (value.startswith("'") and value.endswith("'")):
            value = value[1:-1]
        values[key] = value
    return values


def load_config_with_dotenv(dotenv_path: Path = ROOT / ".env") -> Config:
    for key, value in load_dotenv_values(dotenv_path).items():
        os.environ.setdefault(key, value)
    return load_config()


def seed_from_config(cfg: Config) -> dict[str, Any]:
    examples = load_comment_examples(cfg.comments_path)
    embedder = HashEmbeddingProvider(dimensions=cfg.embedding_dimensions)
    seeded = seed_chroma_collection(cfg, examples, embedder)
    return {
        "backend": "chroma",
        "path": str(cfg.chroma_path),
        "collection": cfg.chroma_collection,
        "comments_path": str(cfg.comments_path),
        "examples": len(examples),
        "seeded": seeded,
    }


def main() -> int:
    try:
        result = seed_from_config(load_config_with_dotenv())
    except ModuleNotFoundError as exc:
        if exc.name == "chromadb":
            print(
                json.dumps(
                    {
                        "backend": "chroma",
                        "error": "chromadb_not_installed",
                        "hint": "Run: python -m pip install -r worker/requirements-optional.txt",
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        raise

    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
