"""Pure-Python inverted-index accelerator for vendored TfidfKNNModel.

Lives outside ``vendor/`` so ``vendor/SHA256SUMS`` stays untouched while
eliminating redundant vectorizations, full corpus scans, and per-call inverse
vocabulary rebuilds.  Every score, tie-break, probability and explanation is
numerically identical to ``TfidfKNNModel``.
"""

from __future__ import annotations

import heapq
import os
import pickle
from collections import defaultdict
from pathlib import Path
from typing import Any

CACHE_VERSION = 2


class FastTfidfKnnIndex:
    """Read-only inverted index built once per loaded ``TfidfKNNModel``."""

    def __init__(self, model: Any) -> None:
        self._model = model
        self._labels: tuple[str, ...] = tuple(model.labels)
        self._k: int = int(model.k)
        self._train_labels: tuple[str, ...] = tuple(model.train_labels)
        self._train_refs: tuple[dict[str, Any], ...] = tuple(model.train_refs)
        self._num_docs: int = len(model.train_vectors)
        self._inverse_vocab: dict[int, str] | None = None

        postings: dict[int, list[tuple[int, float]]] = defaultdict(list)
        for doc_idx, vector in enumerate(model.train_vectors):
            for feat_idx, weight in vector.items():
                postings[feat_idx].append((doc_idx, weight))
        self._postings: dict[int, tuple[tuple[int, float], ...]] = {
            feat_idx: tuple(entries) for feat_idx, entries in postings.items()
        }

    @property
    def model(self) -> Any:
        return self._model

    def _get_inverse_vocab(self) -> dict[int, str]:
        if self._inverse_vocab is None:
            self._inverse_vocab = {
                idx: term for term, idx in self._model.vocabulary.items()
            }
        return self._inverse_vocab

    def _top_scored(
        self,
        query: dict[int, float],
        limit: int,
    ) -> list[tuple[float, int]]:
        num_docs = self._num_docs
        if num_docs == 0 or limit <= 0:
            return []

        scores = [0.0] * num_docs
        postings = self._postings
        touched = False
        for feat_idx, q_val in query.items():
            posting = postings.get(feat_idx)
            if posting is None:
                continue
            touched = True
            for doc_idx, d_val in posting:
                scores[doc_idx] += q_val * d_val

        if not touched:
            return [(0.0, idx) for idx in range(num_docs - 1, max(-1, num_docs - 1 - limit), -1)]

        # Match TfidfKNNModel.nearest_neighbors ordering: (score, doc_idx) descending.
        nonzero = [(s, idx) for idx, s in enumerate(scores) if s > 0.0]
        top = heapq.nlargest(limit, nonzero)
        if len(top) < limit:
            seen = {idx for _, idx in top}
            for doc_idx in range(num_docs - 1, -1, -1):
                if doc_idx not in seen:
                    top.append((0.0, doc_idx))
                    if len(top) >= limit:
                        break
        return top

    def infer(
        self,
        row: dict[str, Any],
        *,
        min_active_confidence: float = 0.0,
        neighbor_limit: int = 3,
        explain_limit: int = 12,
    ) -> tuple[str, float, dict[str, float], list[dict[str, Any]], list[dict[str, Any]]]:
        """Single-pass predict + nearest_neighbors + explain."""
        query = self._model.vectorize(row)
        need = max(self._k, neighbor_limit, 1)
        top = self._top_scored(query, need)

        train_labels = self._train_labels
        train_refs = self._train_refs
        neighbors = [
            {
                "rank": rank,
                "similarity": round(score, 6),
                "label": train_labels[idx],
                "ref": train_refs[idx],
            }
            for rank, (score, idx) in enumerate(top[:neighbor_limit], start=1)
        ]

        k_slice = top[: self._k]
        if not k_slice:
            probabilities = {label: 1.0 if label == "none" else 0.0 for label in self._labels}
        else:
            votes: dict[str, float] = {label: 0.0 for label in self._labels}
            for score, idx in k_slice:
                votes[train_labels[idx]] += max(round(score, 6), 1e-6)
            total = sum(votes.values()) or 1.0
            probabilities = {label: value / total for label, value in votes.items()}

        label = max(self._labels, key=lambda item: probabilities.get(item, 0.0))
        confidence = probabilities.get(label, 0.0)
        if label != "none" and confidence < min_active_confidence:
            label = "none"
            confidence = probabilities.get("none", 0.0)

        evidence_features: list[dict[str, Any]] = []
        if top:
            _, best_idx = top[0]
            neighbor_vec = self._model.train_vectors[best_idx]
            overlaps: list[tuple[float, int]] = []
            for feat_idx, q_val in query.items():
                d_val = neighbor_vec.get(feat_idx, 0.0)
                if d_val:
                    overlap = q_val * d_val
                    if overlap > 0:
                        overlaps.append((overlap, feat_idx))
            overlaps.sort(reverse=True)
            if overlaps:
                inv_vocab = self._get_inverse_vocab()
                best_label = train_labels[best_idx]
                best_ref = train_refs[best_idx]
                evidence_features = [
                    {
                        "feature": inv_vocab.get(feat_idx, str(feat_idx)),
                        "overlap": round(score, 6),
                        "nearest_label": best_label,
                        "nearest_ref": best_ref,
                    }
                    for score, feat_idx in overlaps[:explain_limit]
                ]

        return label, confidence, probabilities, neighbors, evidence_features

    @staticmethod
    def cache_path_for(model_path: Path) -> Path:
        return model_path.with_name(f"{model_path.name}.fastidx.v{CACHE_VERSION}.pkl")

    @classmethod
    def load_or_build(cls, model_path: Path, model_loader: Any) -> "FastTfidfKnnIndex":
        """Load a fresh sibling binary cache if valid, else build from JSON."""
        stat = model_path.stat()
        sig = (CACHE_VERSION, stat.st_size, stat.st_mtime_ns)
        cache_path = cls.cache_path_for(model_path)
        if cache_path.is_file():
            try:
                with cache_path.open("rb") as f:
                    payload = pickle.load(f)
                if isinstance(payload, tuple) and len(payload) == 2 and payload[0] == sig:
                    return payload[1]
            except Exception:
                pass

        model = model_loader()
        index = cls(model)
        try:
            tmp_path = cache_path.with_suffix(f".tmp.{os.getpid()}")
            with tmp_path.open("wb") as f:
                pickle.dump((sig, index), f, protocol=pickle.HIGHEST_PROTOCOL)
            os.replace(tmp_path, cache_path)
        except OSError:
            pass
        return index


__all__ = ["FastTfidfKnnIndex"]
