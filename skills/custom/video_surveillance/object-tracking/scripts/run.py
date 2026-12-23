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

SKILL = "object-tracking"
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "deerflow_config.json"


def bbox_iou(a: list[float] | None, b: list[float] | None) -> float:
    if not a or not b or len(a) != 4 or len(b) != 4:
        return 0.0
    ix1, iy1 = max(a[0], b[0]), max(a[1], b[1])
    ix2, iy2 = min(a[2], b[2]), min(a[3], b[3])
    inter = max(0.0, ix2 - ix1) * max(0.0, iy2 - iy1)
    if inter <= 0.0:
        return 0.0
    area_a = max(0.0, a[2] - a[0]) * max(0.0, a[3] - a[1])
    area_b = max(0.0, b[2] - b[0]) * max(0.0, b[3] - b[1])
    union = area_a + area_b - inter
    return 0.0 if union <= 0.0 else inter / union


def hungarian_min_assignment(cost_matrix: list[list[float]]) -> list[tuple[int, int]]:
    """Pure-Python Kuhn-Munkres optimal 1-to-1 assignment for rectangular cost matrices."""
    if not cost_matrix or not cost_matrix[0]:
        return []
    n_rows = len(cost_matrix)
    n_cols = len(cost_matrix[0])
    transposed = False
    if n_rows > n_cols:
        cost_matrix = [[cost_matrix[r][c] for r in range(n_rows)] for c in range(n_cols)]
        n_rows, n_cols = n_cols, n_rows
        transposed = True

    u = [0.0] * (n_rows + 1)
    v = [0.0] * (n_cols + 1)
    p = [0] * (n_cols + 1)
    way = [0] * (n_cols + 1)

    for i in range(1, n_rows + 1):
        p[0] = i
        j0 = 0
        minv = [float("inf")] * (n_cols + 1)
        used = [False] * (n_cols + 1)
        while True:
            used[j0] = True
            i0 = p[j0]
            delta = float("inf")
            j1 = 0
            row = cost_matrix[i0 - 1]
            for j in range(1, n_cols + 1):
                if not used[j]:
                    cur = row[j - 1] - u[i0] - v[j]
                    if cur < minv[j]:
                        minv[j] = cur
                        way[j] = j0
                    if minv[j] < delta:
                        delta = minv[j]
                        j1 = j
            for j in range(n_cols + 1):
                if used[j]:
                    u[p[j]] += delta
                    v[j] -= delta
                else:
                    minv[j] -= delta
            j0 = j1
            if p[j0] == 0:
                break
        while True:
            j1 = way[j0]
            p[j0] = p[j1]
            j0 = j1
            if j0 == 0:
                break

    pairs: list[tuple[int, int]] = []
    for j in range(1, n_cols + 1):
        if p[j] != 0:
            r, c = p[j] - 1, j - 1
            pairs.append((c, r) if transposed else (r, c))
    return pairs


def _frame_time_value(det: dict[str, Any], frame_idx: int) -> float | None:
    el = det.get("source_elapsed_seconds")
    if el is not None:
        try:
            return float(el)
        except (TypeError, ValueError):
            pass
    ts = det.get("timestamp")
    if ts:
        try:
            return parse_time(str(ts)).timestamp()
        except (TypeError, ValueError):
            pass
    return None


def main() -> int:
    p = argparse.ArgumentParser(description="Associate detections into tracks with 1-to-1 optimal assignment.")
    p.add_argument("--input", help="Optional JSON payload; CLI flags override matching fields.")
    p.add_argument("--detections-json")
    p.add_argument("--camera-id")
    p.add_argument("--association-distance-pixels", type=float)
    p.add_argument("--stationary-distance-pixels", type=float)
    p.add_argument("--max-missed-frames", type=int, help="Frames without match before closing a track (default 5).")
    p.add_argument("--max-gap-seconds", type=float, help="Max elapsed seconds gap before closing a track (default 5.0).")
    p.add_argument("--config")
    p.add_argument("--output")
    args = p.parse_args()
    input_data = load_input(args.input)
    config_path = args.config or (str(DEFAULT_CONFIG_PATH) if DEFAULT_CONFIG_PATH.is_file() else None)
    config = load_config(config_path)
    camera_id = args.camera_id or input_value(input_data, "camera_id")
    tracking = config.get("tracking", {})
    max_dist = float(args.association_distance_pixels or input_value(input_data, "association_distance_pixels") or tracking.get("association_distance_pixels", 120))
    stationary = float(args.stationary_distance_pixels or input_value(input_data, "stationary_distance_pixels") or tracking.get("stationary_distance_pixels", 25))
    max_missed_frames = int(args.max_missed_frames if args.max_missed_frames is not None else input_value(input_data, "max_missed_frames", default=tracking.get("max_missed_frames", 5)))
    max_gap_seconds = float(args.max_gap_seconds if args.max_gap_seconds is not None else input_value(input_data, "max_gap_seconds", default=tracking.get("max_gap_seconds", 5.0)))

    detections_source = load_list(args.detections_json, "detections") if args.detections_json else input_list(input_data, "detections")
    precomputed_tracks = input_list(input_data, "tracks")
    if precomputed_tracks and not detections_source:
        return emit(success(SKILL, {"tracks": precomputed_tracks}), args.output)

    detections = sorted(
        detections_source,
        key=lambda d: (0, float(d["source_elapsed_seconds"])) if d.get("source_elapsed_seconds") is not None else (1, d.get("timestamp") or ""),
    )

    active: list[dict[str, Any]] = []
    closed: list[dict[str, Any]] = []
    next_track_num = 1
    BIG = 1e9

    for frame_idx, det in enumerate(detections):
        frame_time = _frame_time_value(det, frame_idx)
        # Expire stale tracks so newly entering targets are not hijacked
        still_active: list[dict[str, Any]] = []
        for trk in active:
            frame_gap = frame_idx - trk["last_frame_idx"]
            time_gap = (frame_time - trk["last_time_val"]) if (frame_time is not None and trk["last_time_val"] is not None) else 0.0
            if frame_gap > max_missed_frames or (max_gap_seconds > 0 and time_gap > max_gap_seconds):
                closed.append(trk)
            else:
                still_active.append(trk)
        active = still_active

        objects = [o for o in (det.get("objects") or []) if isinstance(o, dict) and isinstance(o.get("bbox"), list) and len(o["bbox"]) == 4]
        by_label: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for obj in objects:
            by_label[str(obj.get("label") or "unknown")].append(obj)

        for label, objs in by_label.items():
            label_tracks = [t for t in active if t["label"] == label]
            matched_obj_indices: set[int] = set()

            if label_tracks and objs:
                cost_matrix: list[list[float]] = []
                for trk in label_tracks:
                    last_center = trk["trajectory"][-1]
                    last_bbox = trk.get("last_bbox")
                    row: list[float] = []
                    for obj in objs:
                        center = bbox_center(obj["bbox"])
                        dist = distance(last_center, center)
                        iou = bbox_iou(last_bbox, obj["bbox"])
                        # Allow match if within max_dist OR meaningful IoU overlap
                        if dist <= max_dist or iou >= 0.15:
                            # Lower cost is better; combine normalized distance and (1 - IoU)
                            norm_dist = dist / max(max_dist, 1.0)
                            row.append(0.6 * norm_dist + 0.4 * (1.0 - iou))
                        else:
                            row.append(BIG)
                    cost_matrix.append(row)

                for t_idx, o_idx in hungarian_min_assignment(cost_matrix):
                    if cost_matrix[t_idx][o_idx] >= BIG * 0.5:
                        continue
                    trk = label_tracks[t_idx]
                    obj = objs[o_idx]
                    matched_obj_indices.add(o_idx)
                    center = bbox_center(obj["bbox"])
                    bc = bbox_bottom_center(obj["bbox"])
                    trk["end_time"] = det.get("timestamp")
                    trk["end_elapsed_seconds"] = det.get("source_elapsed_seconds")
                    trk["last_bbox"] = obj["bbox"]
                    trk["last_frame_idx"] = frame_idx
                    trk["last_time_val"] = frame_time
                    trk["trajectory"].append(center)
                    trk["trajectory_points"].append({
                        "t": det.get("source_elapsed_seconds"),
                        "timestamp": det.get("timestamp"),
                        "x": round(center[0], 2),
                        "y": round(center[1], 2),
                        "bottom_center": [round(bc[0], 2), round(bc[1], 2)],
                        "bbox": [round(float(v), 2) for v in obj["bbox"]],
                        "frame_id": det.get("frame_id"),
                    })
                    trk["confidences"].append(float(obj.get("confidence", 0)))
                    if det.get("frame_id"):
                        trk["evidence_frame_ids"].append(det["frame_id"])

            # Spawn new tracks for unmatched detections in this frame
            for o_idx, obj in enumerate(objs):
                if o_idx in matched_obj_indices:
                    continue
                center = bbox_center(obj["bbox"])
                bc = bbox_bottom_center(obj["bbox"])
                trk = {
                    "track_id": f"track_{next_track_num:04d}",
                    "camera_id": camera_id,
                    "label": label,
                    "start_time": det.get("timestamp"),
                    "end_time": det.get("timestamp"),
                    "start_elapsed_seconds": det.get("source_elapsed_seconds"),
                    "end_elapsed_seconds": det.get("source_elapsed_seconds"),
                    "last_bbox": obj["bbox"],
                    "last_frame_idx": frame_idx,
                    "last_time_val": frame_time,
                    "trajectory": [center],
                    "trajectory_points": [{
                        "t": det.get("source_elapsed_seconds"),
                        "timestamp": det.get("timestamp"),
                        "x": round(center[0], 2),
                        "y": round(center[1], 2),
                        "bottom_center": [round(bc[0], 2), round(bc[1], 2)],
                        "bbox": [round(float(v), 2) for v in obj["bbox"]],
                        "frame_id": det.get("frame_id"),
                    }],
                    "confidences": [float(obj.get("confidence", 0))],
                    "evidence_frame_ids": [det["frame_id"]] if det.get("frame_id") else [],
                }
                next_track_num += 1
                active.append(trk)

    all_tracks = closed + active
    all_tracks.sort(key=lambda t: t["track_id"])

    tracks = []
    for t in all_tracks:
        if t.get("start_elapsed_seconds") is not None and t.get("end_elapsed_seconds") is not None:
            duration = max(0.0, float(t["end_elapsed_seconds"]) - float(t["start_elapsed_seconds"]))
        elif t.get("start_time") and t.get("end_time"):
            duration = max(0.0, (parse_time(t["end_time"]) - parse_time(t["start_time"])).total_seconds())
        else:
            duration = None
        pts = t["trajectory"]
        if len(pts) > 1:
            xs = [pt[0] for pt in pts]
            ys = [pt[1] for pt in pts]
            bbox_span = math.hypot(max(xs) - min(xs), max(ys) - min(ys))
            path_len = sum(distance(pts[i - 1], pts[i]) for i in range(1, len(pts)))
            effective_disp = max(distance(pts[0], pts[-1]), bbox_span)
        else:
            bbox_span = 0.0
            path_len = 0.0
            effective_disp = 0.0
        tracks.append({
            "track_id": t["track_id"],
            "camera_id": t["camera_id"],
            "label": t["label"],
            "start_time": t.get("start_time"),
            "end_time": t.get("end_time"),
            "start_elapsed_seconds": t.get("start_elapsed_seconds"),
            "end_elapsed_seconds": t.get("end_elapsed_seconds"),
            "time_reference": "absolute" if t.get("start_time") else "relative",
            "duration_seconds": round(duration, 3) if duration is not None else None,
            "last_bbox": t.get("last_bbox"),
            "trajectory": [[round(x, 2), round(y, 2)] for x, y in pts],
            "trajectory_points": t["trajectory_points"],
            "path_length_pixels": round(path_len, 2),
            "displacement_pixels": round(effective_disp, 2),
            "movement_state": "stationary" if effective_disp <= stationary else "moving",
            "confidence": round(sum(t["confidences"]) / max(len(t["confidences"]), 1), 4),
            "evidence_frame_ids": t["evidence_frame_ids"],
        })
    return emit(success(SKILL, {"tracks": tracks, "association_algorithm": "hungarian_iou_distance"}), args.output)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SkillInputError as exc:
        raise SystemExit(emit(failed(SKILL, exc.code, exc.message), argv_output()))
