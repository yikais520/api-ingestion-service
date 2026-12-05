"""Unit tests for the deterministic HashedNgramEmbedder."""

import math

import pytest

from api_ingestion_service.embeddings import EMBEDDING_DIMENSIONS, HashedNgramEmbedder


def _cosine(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


def test_embedder_is_deterministic_and_unit_normalized() -> None:
    """Identical input produces identical L2-normalized vectors."""
    embedder = HashedNgramEmbedder()
    v1 = embedder.embed("Magenta Max dropped call retention credit")
    v2 = embedder.embed("Magenta Max dropped call retention credit")

    assert embedder.dimensions == EMBEDDING_DIMENSIONS
    assert len(v1) == EMBEDDING_DIMENSIONS
    assert v1 == v2
    norm = math.sqrt(sum(c * c for c in v1))
    assert math.isclose(norm, 1.0, rel_tol=1e-6)


def test_embedder_never_emits_zero_vector_for_punctuation_or_whitespace() -> None:
    """Non-alphanumeric inputs produce a unit vector (prevents pgvector NaN)."""
    embedder = HashedNgramEmbedder(dimensions=32)
    for edge_text in ("", "   ", "??? !!! ---"):
        vec = embedder.embed(edge_text)
        assert len(vec) == 32
        norm = math.sqrt(sum(c * c for c in vec))
        assert math.isclose(norm, 1.0, rel_tol=1e-6)


def test_embedder_scores_related_telecom_text_closer_than_unrelated_text() -> None:
    """Related words and morphological variants share higher cosine similarity."""
    embedder = HashedNgramEmbedder()
    query = embedder.embed("canceling plan due to dropped calls")
    related = embedder.embed("cancellation save playbook for dropped call complaints")
    unrelated = embedder.embed("international roaming invoice autopay setup")

    assert _cosine(query, related) > _cosine(query, unrelated)


def test_embed_batch_and_invalid_dimensions() -> None:
    """embed_batch matches sequential embed() calls and rejects tiny dimensions."""
    embedder = HashedNgramEmbedder(dimensions=16)
    texts = ["Go5G Plus promo", "Essentials billing"]
    assert embedder.embed_batch(texts) == [embedder.embed(t) for t in texts]

    with pytest.raises(ValueError, match="at least 8"):
        HashedNgramEmbedder(dimensions=4)
