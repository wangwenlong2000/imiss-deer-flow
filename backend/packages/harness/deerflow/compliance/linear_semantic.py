"""Lightweight pure-NumPy L2-regularized TF-IDF multi-class linear classifier.

Provides fast (<2 ms/row) offline semantic classification trained strictly on
labelled compliance data without any third-party ML framework (only NumPy +
stdlib) and without touching vendored detector packages.
"""

from __future__ import annotations

import json
import math
import re
import threading
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

from deerflow.compliance.contract import DetectionUnit
from deerflow.compliance.detectors.model_tfidf_knn.row_builder import build_row
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.feature_extractor import (
    extract_features,
)

ALL_SEMANTIC_LABELS: tuple[str, ...] = (
    "none",
    "struct_id",
    "geo_loc",
    "hardcoded_cred",
    "illegal_content",
    "political",
    "text_id",
    "confidential",
    "video_meta_leak",
    "re_identify",
    "domain",
)

CN_RUN_RE = re.compile(r"[\u4e00-\u9fff]{2,}")
EN_WORD_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]{2,}")

_linear_lock = threading.Lock()
_linear_cache: dict[str, "LinearSemanticClassifier"] = {}


def _extract_rich_features_from_parts(
    *,
    features: Mapping[str, Any],
    data_type: str | None,
    gate: str,
    raw_text: str,
) -> Counter[str]:
    row = build_row(features=dict(features), data_type=data_type, gate=gate)
    feats: Counter[str] = extract_features(row)
    for run in CN_RUN_RE.findall(raw_text):
        length = len(run)
        for n in (2, 3, 4):
            if length >= n:
                for i in range(length - n + 1):
                    feats[f"cg{n}:{run[i : i + n]}"] += 1
    for word in EN_WORD_RE.findall(raw_text.lower()):
        if len(word) <= 28:
            feats[f"ew:{word}"] += 1
    feats[f"meta_dt:{(data_type or 'unknown').strip().lower()}"] += 2
    feats[f"meta_gate:{gate}"] += 2
    return feats


def extract_rich_features_from_unit(unit: DetectionUnit) -> Counter[str]:
    features: dict[str, Any] = {}
    text_parts: list[str] = []
    for item in unit.field_items:
        features[item.path] = item.value
        if item.value is not None:
            text_parts.append(str(item.value))
    uploaded_file = isinstance(unit.raw, Mapping) and unit.raw.get("kind") == "uploaded_file"
    for item in unit.text_items:
        key = "content" if uploaded_file else item.source or "content"
        if key in features:
            key = f"{key}.{item.item_id}"
        features[key] = item.text
        if item.text:
            text_parts.append(item.text)
    raw_text = "\n".join(text_parts)
    return _extract_rich_features_from_parts(
        features=features,
        data_type=unit.data_type,
        gate=unit.gate,
        raw_text=raw_text,
    )


class LinearSemanticClassifier:
    """Calibrated multi-class L2-regularized TF-IDF softmax classifier."""

    def __init__(
        self,
        *,
        labels: Sequence[str] = ALL_SEMANTIC_LABELS,
        vocabulary: Mapping[str, int] | None = None,
        idf: np.ndarray | None = None,
        weights: np.ndarray | None = None,
        bias: np.ndarray | None = None,
    ) -> None:
        self.labels: tuple[str, ...] = tuple(labels)
        self.vocabulary: dict[str, int] = dict(vocabulary or {})
        self.idf: np.ndarray = idf if idf is not None else np.zeros(0, dtype=np.float32)
        self.weights: np.ndarray = weights if weights is not None else np.zeros((len(self.labels), 0), dtype=np.float32)
        self.bias: np.ndarray = bias if bias is not None else np.zeros(len(self.labels), dtype=np.float32)

    def _vectorize(self, feats: Counter[str]) -> tuple[np.ndarray, np.ndarray]:
        vocab = self.vocabulary
        idf = self.idf
        cols: list[int] = []
        vals: list[float] = []
        for term, count in feats.items():
            idx = vocab.get(term)
            if idx is not None:
                cols.append(idx)
                vals.append((1.0 + math.log(min(int(count), 16))) * float(idf[idx]))
        if not cols:
            return np.empty(0, dtype=np.int32), np.empty(0, dtype=np.float32)
        vec = np.asarray(vals, dtype=np.float32)
        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec /= norm
        return np.asarray(cols, dtype=np.int32), vec

    def predict_proba_features(self, feats: Counter[str]) -> dict[str, float]:
        cols, vec = self._vectorize(feats)
        if len(cols) == 0:
            logits = self.bias.copy()
        else:
            logits = self.weights[:, cols] @ vec + self.bias
        logits = logits - float(np.max(logits))
        exp_l = np.exp(logits)
        probs = exp_l / float(np.sum(exp_l))
        return {label: float(probs[i]) for i, label in enumerate(self.labels)}

    def predict_unit(self, unit: DetectionUnit) -> tuple[str, float, dict[str, float]]:
        feats = extract_rich_features_from_unit(unit)
        probs = self.predict_proba_features(feats)
        best_label = max(self.labels, key=lambda l: probs.get(l, 0.0))
        return best_label, probs.get(best_label, 0.0), probs

    @classmethod
    def fit_from_feature_counters(
        cls,
        raw_feats: Sequence[Counter[str]],
        labels_list: Sequence[str],
        *,
        labels: Sequence[str] = ALL_SEMANTIC_LABELS,
        C: float = 25.0,
        alpha_weight: float = 0.50,
        epochs: int = 200,
        lr: float = 5.0,
        min_df: int = 2,
        max_df_ratio: float = 0.60,
        max_features: int = 35000,
    ) -> "LinearSemanticClassifier":
        n_docs = len(raw_feats)
        df: Counter[str] = Counter()
        cf: Counter[str] = Counter()
        for f in raw_feats:
            df.update(f.keys())
            cf.update(f)
        max_df = max(min_df, int(max_df_ratio * n_docs))
        vocab_terms = [t for t, _ in cf.most_common() if min_df <= df[t] <= max_df][:max_features]
        vocab = {t: i for i, t in enumerate(vocab_terms)}
        V = len(vocab_terms)
        K = len(labels)
        idf = np.array(
            [math.log((n_docs + 1.0) / (df[t] + 1.0)) + 1.0 for t in vocab_terms],
            dtype=np.float32,
        )

        X = np.zeros((n_docs, V), dtype=np.float32)
        for row_i, f in enumerate(raw_feats):
            cols: list[int] = []
            vals: list[float] = []
            for t, c in f.items():
                j = vocab.get(t)
                if j is not None:
                    cols.append(j)
                    vals.append((1.0 + math.log(min(int(c), 16))) * float(idf[j]))
            if cols:
                v = np.asarray(vals, dtype=np.float32)
                nrm = float(np.linalg.norm(v))
                if nrm > 0.0:
                    v /= nrm
                X[row_i, cols] = v

        lbl_to_k = {l: i for i, l in enumerate(labels)}
        y = np.array([lbl_to_k.get(l, 0) for l in labels_list], dtype=np.int32)
        Y = np.zeros((n_docs, K), dtype=np.float32)
        Y[np.arange(n_docs), y] = 1.0

        cls_counts = np.bincount(y, minlength=K).astype(np.float32)
        cls_w = np.where(
            cls_counts > 0,
            (n_docs / (K * np.maximum(cls_counts, 1.0))) ** alpha_weight,
            1.0,
        )
        sw = cls_w[y][:, None]

        W = np.zeros((K, V), dtype=np.float32)
        b = np.zeros(K, dtype=np.float32)
        vW = np.zeros_like(W)
        vb = np.zeros_like(b)
        reg = 1.0 / (C * max(n_docs, 1))

        for ep in range(epochs):
            logits = X @ W.T + b
            logits -= logits.max(axis=1, keepdims=True)
            exp_l = np.exp(logits)
            probs = exp_l / exp_l.sum(axis=1, keepdims=True)
            diff = (probs - Y) * sw / n_docs
            gW = diff.T @ X + reg * W
            gb = diff.sum(axis=0)
            cur_lr = lr * (0.5 * (1.0 + math.cos(math.pi * ep / epochs)))
            vW = 0.9 * vW - cur_lr * gW
            vb = 0.9 * vb - cur_lr * gb
            W += vW
            b += vb

        return cls(labels=labels, vocabulary=vocab, idf=idf, weights=W, bias=b)

    def save(self, path: str | Path) -> None:
        out = Path(path)
        out.parent.mkdir(parents=True, exist_ok=True)
        ordered_terms = [t for t, _ in sorted(self.vocabulary.items(), key=lambda kv: kv[1])]
        np.savez_compressed(
            out,
            labels=np.array(self.labels, dtype=object),
            vocab_json=np.array(json.dumps(ordered_terms, ensure_ascii=False)),
            idf=self.idf.astype(np.float32),
            weights=self.weights.astype(np.float16),
            bias=self.bias.astype(np.float32),
        )

    @classmethod
    def load(cls, path: str | Path) -> "LinearSemanticClassifier":
        with np.load(Path(path), allow_pickle=True) as data:
            labels = tuple(str(x) for x in data["labels"].tolist())
            ordered_terms = json.loads(str(data["vocab_json"].item()))
            vocab = {term: i for i, term in enumerate(ordered_terms)}
            idf = data["idf"].astype(np.float32)
            weights = data["weights"].astype(np.float32)
            bias = data["bias"].astype(np.float32)
        return cls(labels=labels, vocabulary=vocab, idf=idf, weights=weights, bias=bias)


def resolve_linear_model_path(raw_path: str) -> Path:
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return candidate
    from_cwd = Path.cwd() / candidate
    if from_cwd.exists():
        return from_cwd
    # linear_semantic.py lives at <root>/backend/packages/harness/deerflow/compliance/
    repo_root = Path(__file__).resolve().parents[5]
    return repo_root / candidate


def load_linear_model(model_path: str | Path) -> LinearSemanticClassifier:
    resolved = resolve_linear_model_path(str(model_path)).resolve()
    key = str(resolved)
    cached = _linear_cache.get(key)
    if cached is not None:
        return cached
    with _linear_lock:
        cached = _linear_cache.get(key)
        if cached is not None:
            return cached
        model = LinearSemanticClassifier.load(resolved)
        _linear_cache[key] = model
        return model


def clear_linear_model_cache() -> None:
    with _linear_lock:
        _linear_cache.clear()


__all__ = [
    "ALL_SEMANTIC_LABELS",
    "LinearSemanticClassifier",
    "clear_linear_model_cache",
    "extract_rich_features_from_unit",
    "load_linear_model",
    "resolve_linear_model_path",
]
