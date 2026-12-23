#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import shutil
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha1, sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

try:
    import yaml
except Exception:
    yaml = None

VERSION = "1.0.0"

class SkillInputError(Exception):
    """Input file could not be loaded; reported through the standard failure contract."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def argv_output() -> str | None:
    """Best-effort --output path so early input failures still honour it."""
    argv = sys.argv
    if "--output" in argv:
        index = argv.index("--output")
        if index + 1 < len(argv):
            return argv[index + 1]
    return None


def load_structured(path: str | None) -> Any:
    if not path:
        return {}
    source = Path(path)
    if not source.exists():
        raise SkillInputError("INPUT_NOT_FOUND", f"Input file not found: {path}")
    if source.is_dir():
        raise SkillInputError("INPUT_NOT_FOUND", f"Input path is a directory, not a file: {path}")
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as exc:
        raise SkillInputError("INPUT_UNREADABLE", f"Could not read input file {path}: {exc}") from exc
    if source.suffix.lower() in {".yaml", ".yml"}:
        if yaml is None:
            raise SkillInputError("INPUT_INVALID_YAML", "PyYAML is required to read YAML files")
        try:
            return yaml.safe_load(text) or {}
        except Exception as exc:  # noqa: BLE001 - yaml raises library specific errors
            raise SkillInputError("INPUT_INVALID_YAML", f"Invalid YAML in {path}: {exc}") from exc
    if not text.strip():
        return {}
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise SkillInputError("INPUT_INVALID_JSON", f"Invalid JSON in {path}: {exc}") from exc

def load_config(path: str | None) -> dict[str, Any]:
    data = load_structured(path)
    return data if isinstance(data, dict) else {}

def load_list(path: str | None, key: str) -> list[dict[str, Any]]:
    data = load_structured(path)
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        value = data.get(key) or data.get("data", {}).get(key, [])
        return value if isinstance(value, list) else []
    return []

def load_dict(path: str | None, key: str | None = None) -> dict[str, Any]:
    data = load_structured(path)
    if not isinstance(data, dict):
        return {}
    if key and key in data and isinstance(data[key], dict):
        return data[key]
    if key and isinstance(data.get("data"), dict) and isinstance(data["data"].get(key), dict):
        return data["data"][key]
    return data

def load_input(path: str | None) -> dict[str, Any]:
    data = load_structured(path)
    return data if isinstance(data, dict) else {}

def input_value(input_data: dict[str, Any], *keys: str, default: Any = None) -> Any:
    nested = input_data.get("data") if isinstance(input_data.get("data"), dict) else {}
    for key in keys:
        if input_data.get(key) is not None:
            return input_data[key]
        if nested.get(key) is not None:
            return nested[key]
    return default

def input_list(input_data: dict[str, Any], key: str) -> list[dict[str, Any]]:
    value = input_value(input_data, key, default=[])
    return value if isinstance(value, list) else []

def input_dict(input_data: dict[str, Any], key: str) -> dict[str, Any]:
    value = input_value(input_data, key, default={})
    return value if isinstance(value, dict) else {}

def parse_json_arg(value: str | None, default: Any) -> Any:
    return json.loads(value) if value else default

def success(skill: str, data: dict[str, Any], confidence: float = 1.0) -> dict[str, Any]:
    return {"skill": skill, "version": VERSION, "status": "success", "confidence": round(float(confidence), 4), "data": data}

def failed(skill: str, code: str, message: str, retryable: bool = False, detail: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"skill": skill, "version": VERSION, "status": "failed", "error_code": code, "message": message, "retryable": retryable, "detail": detail or {}}

def emit(result: dict[str, Any], output: str | None) -> int:
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if output:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if result.get("status") == "success" else 1

def parse_time(value: str | None, fallback: datetime | None = None) -> datetime:
    if not value:
        return fallback or datetime.now().astimezone()
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def iso_add_seconds(value: str, seconds: int | float) -> str:
    return (parse_time(value) + timedelta(seconds=float(seconds))).isoformat()

def bbox_center(bbox: list[float]) -> tuple[float, float]:
    x1, y1, x2, y2 = bbox
    return ((x1 + x2) / 2, (y1 + y2) / 2)

def bbox_bottom_center(bbox: list[float]) -> tuple[float, float]:
    x1, _, x2, y2 = bbox
    return ((x1 + x2) / 2, y2)

def bbox_area(bbox: list[float]) -> float:
    x1, y1, x2, y2 = bbox
    return max(0.0, x2 - x1) * max(0.0, y2 - y1)

def bbox_overlap(a: list[float], b: list[float]) -> float:
    ax1, ay1, ax2, ay2 = a
    bx1, by1, bx2, by2 = b
    inter = bbox_area([max(ax1, bx1), max(ay1, by1), min(ax2, bx2), min(ay2, by2)])
    base = bbox_area(a)
    return 0.0 if base <= 0 else inter / base

def polygon_bounds(polygon: list[list[float]]) -> list[float]:
    xs = [p[0] for p in polygon]
    ys = [p[1] for p in polygon]
    return [min(xs), min(ys), max(xs), max(ys)] if xs and ys else [0, 0, 0, 0]

def polygon_area(polygon: list[list[float]]) -> float:
    if len(polygon) < 3:
        return 0.0
    total = 0.0
    for i, (x1, y1) in enumerate(polygon):
        x2, y2 = polygon[(i + 1) % len(polygon)]
        total += x1 * y2 - x2 * y1
    return abs(total) / 2

def point_in_polygon(point: tuple[float, float], polygon: list[list[float]]) -> bool:
    x, y = point
    inside = False
    j = len(polygon) - 1
    for i, (xi, yi) in enumerate(polygon):
        xj, yj = polygon[j]
        if (yi > y) != (yj > y):
            x_at_y = (xj - xi) * (y - yi) / ((yj - yi) or 1e-9) + xi
            if x < x_at_y:
                inside = not inside
        j = i
    return inside

def distance(a: tuple[float, float], b: tuple[float, float]) -> float:
    return math.hypot(a[0] - b[0], a[1] - b[1])

def subject_id(item: dict[str, Any]) -> str:
    return item.get("track_id") or item.get("object_id") or item.get("id") or "unknown"

def iter_detection_objects(detections: list[dict[str, Any]]):
    for detection in detections:
        for obj in detection.get("objects", []):
            enriched = dict(obj)
            enriched.setdefault("frame_id", detection.get("frame_id"))
            enriched.setdefault("timestamp", detection.get("timestamp"))
            yield enriched

SKILL = "evidence-snapshot"
SHARED_ROOT = Path(__file__).resolve().parents[2]
if str(SHARED_ROOT) not in sys.path:
    sys.path.insert(0, str(SHARED_ROOT))

from _shared.common import apply_image_mask_cv2, sha256_file  # noqa: E402


def apply_mask_if_needed(uri: str, config: dict[str, Any], regions: list[dict[str, Any]]):
    privacy_cfg = config.get("privacy_masking", {}) if isinstance(config.get("privacy_masking"), dict) else {}
    if not privacy_cfg.get("enabled", True) or not regions:
        return uri, False, None
    path = Path(uri.removeprefix("file://"))
    if not path.exists():
        return uri, False, "IMAGE_NOT_FOUND"
    try:
        import cv2
    except ModuleNotFoundError:
        return uri, False, "OPENCV_MISSING"
    image = cv2.imread(str(path))
    if image is None:
        return uri, False, "IMAGE_READ_FAILED"
    method = str(privacy_cfg.get("method") or "gaussian_blur")
    strength = int(privacy_cfg.get("strength") or 20)
    apply_image_mask_cv2(image, regions, method=method, strength=strength)
    out = path.with_name(f"{path.stem}_masked{path.suffix}")
    if not cv2.imwrite(str(out), image):
        return uri, False, "IMAGE_WRITE_FAILED"
    return str(out), True, None


def main() -> int:
    p = argparse.ArgumentParser(description="Create snapshot evidence for an event.")
    p.add_argument("--input", help="Optional JSON payload; CLI flags override matching fields.")
    p.add_argument("--event-json")
    p.add_argument("--frames-json")
    p.add_argument("--output-dir")
    p.add_argument("--sensitive-regions-json")
    p.add_argument("--config")
    p.add_argument("--output")
    args = p.parse_args()
    input_data = load_input(args.input)
    config = load_config(args.config)
    event = load_dict(args.event_json, "event") if args.event_json else input_dict(input_data, "event") or input_data
    event_id = event.get("event_id")
    if not event_id:
        return emit(failed(SKILL, "MISSING_EVENT_ID", "event_id is required"), args.output)
    frames = load_list(args.frames_json, "frames") if args.frames_json else input_list(input_data, "frames")
    evidence_ids = [str(x) for x in (event.get("evidence_frame_ids") or []) if x]
    evidence_id_set = set(evidence_ids)
    matched_frame = next((f for f in frames if str(f.get("frame_id") or "") in evidence_id_set), None)
    if evidence_id_set and matched_frame is None and not event.get("image_uri"):
        return emit(
            failed(
                SKILL,
                "EVIDENCE_FRAME_NOT_FOUND",
                f"None of evidence_frame_ids {evidence_ids} were found in provided frames",
            ),
            args.output,
        )
    frame = matched_frame if matched_frame is not None else (frames[0] if frames else {})
    source_uri = frame.get("image_uri") or event.get("image_uri")
    if not source_uri:
        return emit(
            failed(SKILL, "SOURCE_NOT_FOUND", f"No source image_uri available for event {event_id}"),
            args.output,
        )
    source = Path(str(source_uri).removeprefix("file://"))
    if not source.exists() or not source.is_file():
        return emit(
            failed(SKILL, "SOURCE_NOT_FOUND", f"Evidence source image not found: {source}"),
            args.output,
        )
    output_dir = args.output_dir or input_value(input_data, "output_dir") or config.get("output_dir", "outputs")
    out_dir = Path(output_dir) / "evidence"
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        return emit(failed(SKILL, "OUTPUT_DIR_UNAVAILABLE", f"Could not create output directory: {out_dir}: {exc}", True), args.output)

    evidence_path = out_dir / f"{event_id}_snapshot{source.suffix or '.jpg'}"
    shutil.copyfile(source, evidence_path)
    evidence_uri = str(evidence_path)

    regions = load_list(args.sensitive_regions_json, "sensitive_regions") if args.sensitive_regions_json else input_list(input_data, "sensitive_regions")
    evidence_uri, masked, mask_err = apply_mask_if_needed(evidence_uri, config, regions)
    if mask_err:
        return emit(failed(SKILL, mask_err, f"Failed to mask evidence snapshot: {mask_err}"), args.output)

    final_path = Path(evidence_uri)
    data = {
        "evidence_id": f"EVD_{uuid4().hex[:8]}",
        "event_id": event_id,
        "type": "snapshot",
        "uri": evidence_uri,
        "source_image_uri": str(source),
        "frame_id": frame.get("frame_id"),
        "timestamp": frame.get("timestamp") or event.get("event_time") or event.get("start_time"),
        "camera_id": frame.get("camera_id") or event.get("camera_id"),
        "file_size_bytes": final_path.stat().st_size,
        "hash": sha256_file(final_path),
        "created_at": utc_now_iso(),
        "privacy_masked": masked,
    }
    return emit(success(SKILL, data), args.output)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SkillInputError as exc:
        raise SystemExit(emit(failed(SKILL, exc.code, exc.message), argv_output()))
