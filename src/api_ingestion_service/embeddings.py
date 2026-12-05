"""Pluggable text embedding interface and deterministic local embedder.

Week 6 focuses on PostgreSQL + pgvector schema design, indexing, and SQL-level
hybrid search. Providing a ``Protocol`` decouples vector storage from the
embedding backend so Month 3 can swap in OpenAI or local neural embeddings
without changing repository SQL or API contracts.
"""

import hashlib
import math
import re
from collections.abc import Sequence
from typing import Protocol

EMBEDDING_DIMENSIONS = 128

_WORD_PATTERN = re.compile(r"[a-z0-9]+")


class EmbeddingProvider(Protocol):
    """Minimal contract for converting text into fixed-length dense vectors."""

    @property
    def dimensions(self) -> int:
        """Dimensionality of every vector emitted by this provider."""
        ...

    def embed(self, text: str) -> list[float]:
        """Embed a single text string into a normalized dense float vector."""
        ...

    def embed_batch(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed a batch of text strings into normalized dense float vectors."""
        ...


class HashedNgramEmbedder:
    """Zero-dependency, deterministic feature-hashing embedder for local/CI use.

    Combines whole-word tokens (higher weight) with character trigrams (lower
    weight) via signed BLAKE2b hashing, then L2-normalizes to unit length.
    Unit normalization ensures pgvector cosine distance (``<=>``) is well
    defined and avoids NaN distances caused by zero vectors.
    """

    def __init__(self, dimensions: int = EMBEDDING_DIMENSIONS) -> None:
        if dimensions < 8:
            msg = "dimensions must be at least 8"
            raise ValueError(msg)
        self._dimensions = dimensions

    @property
    def dimensions(self) -> int:
        """Return the configured vector dimensionality."""
        return self._dimensions

    def embed(self, text: str) -> list[float]:
        """Convert ``text`` into a unit-normalized vector of length ``dimensions``."""
        vector = [0.0] * self._dimensions
        tokens = _WORD_PATTERN.findall(text.lower())

        if not tokens:
            # Guarantee non-zero vector even for punctuation-only input so
            # pgvector cosine distance (<=>) never evaluates to NaN.
            self._accumulate(vector, f"raw:{text.strip() or 'empty'}", weight=1.0)
        else:
            for token in tokens:
                self._accumulate(vector, f"w:{token}", weight=2.0)
                if len(token) >= 3:
                    padded = f"<{token}>"
                    for idx in range(len(padded) - 2):
                        trigram = padded[idx : idx + 3]
                        self._accumulate(vector, f"g:{trigram}", weight=0.5)

        norm = math.sqrt(sum(component * component for component in vector))
        if norm == 0.0:
            # Hash cancellation guard: force a deterministic unit basis vector.
            fallback_idx = self._hash_bucket(f"fallback:{text}")[0]
            vector[fallback_idx] = 1.0
            return vector

        return [component / norm for component in vector]

    def embed_batch(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed multiple text inputs deterministically in order."""
        return [self.embed(text) for text in texts]

    def _accumulate(self, vector: list[float], feature: str, *, weight: float) -> None:
        bucket, sign = self._hash_bucket(feature)
        vector[bucket] += sign * weight

    def _hash_bucket(self, feature: str) -> tuple[int, float]:
        digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
        raw = int.from_bytes(digest, byteorder="big", signed=False)
        bucket = raw % self._dimensions
        sign = 1.0 if ((raw >> 63) & 1) == 0 else -1.0
        return bucket, sign
