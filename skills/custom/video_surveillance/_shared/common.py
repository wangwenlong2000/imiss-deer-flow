"""Shared helpers for video_surveillance skills (stdlib + optional OpenCV)."""
from __future__ import annotations

import base64
import mimetypes
import os
from hashlib import sha256
from pathlib import Path
from typing import Any

DEFAULT_VIDEO_INDEX = "citybrain-video-library"
DEFAULT_STREETMODEL_BASE_URL = "http://127.0.0.1:3130"
DEFAULT_STREETMODEL_MODEL = "Qwen3-VL-Embedding-2B"
DEFAULT_STREETMODEL_RERANK_MODEL = "Qwen3-VL-Reranker-2B"
DEFAULT_STREETMODEL_VECTOR_FIELD = "video_vector-Qwen3-VL-Embedding-2B_urban_governance"
DEFAULT_STREETMODEL_DIMS = 2048

SUPPORTED_MASK_METHODS = ("gaussian_blur", "pixelate", "solid")


def sha256_file(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"sha256:{digest.hexdigest()}"


def resolve_vector_field(config: dict[str, Any] | None = None) -> str:
    cfg = config if isinstance(config, dict) else {}
    street = cfg.get("streetmodel_embedding") if isinstance(cfg.get("streetmodel_embedding"), dict) else {}
    return str(
        os.getenv("STREETMODEL_VECTOR_FIELD")
        or street.get("vector_field")
        or DEFAULT_STREETMODEL_VECTOR_FIELD
    )


def vector_source_excludes(config: dict[str, Any] | None = None, extra_field: str | None = None) -> list[str]:
    fields = {"vector", DEFAULT_STREETMODEL_VECTOR_FIELD, resolve_vector_field(config)}
    if extra_field:
        fields.add(extra_field)
    return sorted(fields)


def resolve_streetmodel_base_url(config: dict[str, Any] | None = None, cli_value: str | None = None) -> str:
    cfg = config if isinstance(config, dict) else {}
    street = cfg.get("streetmodel_embedding") if isinstance(cfg.get("streetmodel_embedding"), dict) else {}
    raw = cli_value or os.getenv("STREETMODEL_BASE_URL") or street.get("base_url") or DEFAULT_STREETMODEL_BASE_URL
    return str(raw).rstrip("/")


def encode_image_file_base64(path: Path) -> tuple[str, str]:
    raw = path.read_bytes()
    media_type = mimetypes.guess_type(str(path))[0] or "image/jpeg"
    return base64.b64encode(raw).decode("ascii"), media_type


def apply_image_mask_cv2(image: Any, regions: list[Any], method: str = "gaussian_blur", strength: int = 20) -> int:
    """Apply gaussian_blur / pixelate / solid masking in-place onto a BGR OpenCV image.

    Returns the number of non-empty regions actually masked.
    """
    import cv2

    h, w = image.shape[:2]
    masked_count = 0
    for region in regions:
        bbox = region.get("bbox", region) if isinstance(region, dict) else region
        x1, y1, x2, y2 = [int(round(float(v))) for v in bbox]
        x1 = max(0, min(w, x1))
        x2 = max(0, min(w, x2))
        y1 = max(0, min(h, y1))
        y2 = max(0, min(h, y2))
        if x2 <= x1 or y2 <= y1:
            continue
        roi = image[y1:y2, x1:x2]
        if roi.size == 0:
            continue
        if method == "solid":
            image[y1:y2, x1:x2] = 0
        elif method == "pixelate":
            rh, rw = roi.shape[:2]
            block = max(2, int(strength) // 2)
            small_w = max(1, rw // block)
            small_h = max(1, rh // block)
            small = cv2.resize(roi, (small_w, small_h), interpolation=cv2.INTER_LINEAR)
            image[y1:y2, x1:x2] = cv2.resize(small, (rw, rh), interpolation=cv2.INTER_NEAREST)
        else:  # gaussian_blur
            k = max(3, int(strength) * 2 + 1)
            if k % 2 == 0:
                k += 1
            image[y1:y2, x1:x2] = cv2.GaussianBlur(roi, (k, k), 0)
        masked_count += 1
    return masked_count
