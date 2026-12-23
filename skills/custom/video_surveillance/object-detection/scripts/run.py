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

SKILL = "object-detection"
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "deerflow_config.json"
DEFAULT_MODEL_PATH = Path(__file__).resolve().parents[2] / "models" / "yolov8n.pt"

def run_ultralytics(frames, labels, thresholds, model_config):
    try:
        from ultralytics import YOLO
    except ModuleNotFoundError:
        return failed(SKILL, "YOLO_DEPENDENCY_MISSING", "ultralytics is not installed")
    model_path = model_config.get("model_path") or str(DEFAULT_MODEL_PATH)
    if not str(model_path).startswith("/"):
        local_model_path = DEFAULT_MODEL_PATH.parent / str(model_path)
        model_path = str(local_model_path)
    if not Path(str(model_path)).is_file():
        return failed(SKILL, "YOLO_MODEL_NOT_FOUND", f"YOLO model file not found: {model_path}")
    try:
        model = YOLO(model_path)
    except Exception as exc:
        return failed(SKILL, "YOLO_MODEL_LOAD_FAILED", f"Failed to load YOLO model: {exc}")
    label_set = set(labels)
    image_paths: list[Path] = []
    for frame in frames:
        image_path = Path(str(frame.get("image_uri", "")).removeprefix("file://"))
        if not image_path.exists():
            return failed(SKILL, "FRAME_NOT_FOUND", f"Frame image not found: {image_path}")
        image_paths.append(image_path)

    batch_size = max(1, int(model_config.get("batch_size") or 16))
    default_conf = float(model_config.get("default_threshold", 0.25))
    device = model_config.get("device")
    label_map = model_config.get("label_map", {})
    detections = []

    for start_idx in range(0, len(frames), batch_size):
        chunk_frames = frames[start_idx : start_idx + batch_size]
        chunk_paths = [str(p) for p in image_paths[start_idx : start_idx + batch_size]]
        try:
            results = model.predict(source=chunk_paths, conf=default_conf, device=device, verbose=False)
        except Exception as exc:
            return failed(SKILL, "YOLO_INFERENCE_FAILED", f"YOLO inference failed: {exc}", True)
        for offset, (frame, result) in enumerate(zip(chunk_frames, results)):
            frame_index = start_idx + offset
            objects = []
            for box_index, box in enumerate(result.boxes):
                cls_id = int(box.cls[0].item())
                label = result.names.get(cls_id, str(cls_id))
                mapped = label_map.get(label, label)
                conf = float(box.conf[0].item())
                if label_set and mapped not in label_set:
                    continue
                if conf < float(thresholds.get(mapped, 0.0)):
                    continue
                objects.append({
                    "object_id": f"det_{frame_index + 1:04d}_{box_index + 1:03d}",
                    "label": mapped,
                    "confidence": round(conf, 4),
                    "bbox": [round(float(v), 2) for v in box.xyxy[0].tolist()],
                    "model_label": label,
                })
            detections.append({
                "frame_id": frame.get("frame_id"),
                "timestamp": frame.get("timestamp"),
                "source_elapsed_seconds": frame.get("source_elapsed_seconds"),
                "timestamp_display": frame.get("timestamp_display"),
                "time_reference": frame.get("time_reference"),
                "objects": objects,
            })
    vals = [o["confidence"] for d in detections for o in d["objects"]]
    return success(SKILL, {"detections": detections, "model": str(model_path)}, sum(vals) / len(vals) if vals else 0)

def main() -> int:
    p = argparse.ArgumentParser(description="Detect objects in sampled frames.")
    p.add_argument("--input", help="Optional JSON payload; CLI flags override matching fields.")
    p.add_argument("--frames-json")
    p.add_argument("--labels")
    p.add_argument("--provider")
    p.add_argument("--model-path")
    p.add_argument("--batch-size", type=int, help="Inference batch size (default 16).")
    p.add_argument("--config")
    p.add_argument("--output")
    args = p.parse_args()
    input_data = load_input(args.input)
    config_path = args.config or (str(DEFAULT_CONFIG_PATH) if DEFAULT_CONFIG_PATH.is_file() else None)
    config = load_config(config_path)
    frames = load_list(args.frames_json, "frames") if args.frames_json else input_list(input_data, "frames")
    precomputed = input_list(input_data, "detections")
    if precomputed and not frames:
        return emit(success(SKILL, {"detections": precomputed, "model": "precomputed"}), args.output)
    label_value = args.labels if args.labels is not None else input_value(input_data, "labels", default=["person"])
    labels = [x.strip() for x in label_value.split(",") if x.strip()] if isinstance(label_value, str) else list(label_value or [])
    model_config = dict(config.get("models", {}).get("object_detection", {}))
    provider_value = args.provider or input_value(input_data, "provider")
    model_path = args.model_path or input_value(input_data, "model_path")
    if provider_value:
        model_config["provider"] = provider_value
    if model_path:
        model_config["model_path"] = model_path
    if args.batch_size is not None:
        model_config["batch_size"] = max(1, int(args.batch_size))
    provider = model_config.get("provider", "ultralytics")
    if provider == "mock":
        return emit(failed(SKILL, "MOCK_PROVIDER_DISABLED", "mock provider is disabled; use provider=ultralytics for real YOLO inference"), args.output)
    if provider != "ultralytics":
        return emit(failed(SKILL, "UNSUPPORTED_PROVIDER", f"Unsupported object detection provider: {provider}"), args.output)
    result = run_ultralytics(frames, labels, model_config.get("thresholds", {}), model_config)
    return emit(result, args.output)

if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SkillInputError as exc:
        raise SystemExit(
            emit(
                {
                    "skill": SKILL,
                    "version": VERSION,
                    "status": "failed",
                    "error_code": exc.code,
                    "message": exc.message,
                    "retryable": False,
                    "detail": {},
                },
                argv_output(),
            )
        )
