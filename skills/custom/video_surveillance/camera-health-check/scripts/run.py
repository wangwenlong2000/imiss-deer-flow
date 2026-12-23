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

SKILL = "camera-health-check"

DEFAULT_HEALTH_THRESHOLDS = {
    "black_mean_luma": 15.0,
    "black_dark_ratio": 0.92,
    "overexposed_mean_luma": 235.0,
    "overexposed_bright_ratio": 0.65,
    "blur_laplacian_var": 25.0,
    "occluded_low_std_ratio": 0.75,
    "occluded_block_std": 5.0,
    "occluded_edge_ratio": 0.008,
    "frozen_diff_threshold": 0.35,
    "frozen_pair_ratio": 0.8,
}

ISSUE_PENALTIES = {
    "offline": 100,
    "unreadable_frames": 100,
    "black_screen": 70,
    "frozen": 55,
    "occluded": 50,
    "overexposed": 35,
    "blurry": 30,
    "missing_frames": 25,
    "timestamp_anomaly": 20,
}

ISSUE_RECOMMENDATIONS = {
    "offline": "检查摄像头供电、网络链路与录像存储服务，确认设备在线。",
    "unreadable_frames": "抽样帧文件缺失或损坏，请检查视频解码器、存储挂载及磁盘空间。",
    "black_screen": "画面全黑或极暗，请检查镜头盖、红外补光灯、传感器故障或视频编码流。",
    "frozen": "连续多帧画面静止无变化，请排查推流卡死、编解码器死锁或 NVR 缓存异常。",
    "occluded": "画面存在大面积低纹理遮挡，请派运维人员现场排查镜头异物、遮挡或移位。",
    "overexposed": "画面严重过曝，请调整摄像头曝光/背光补偿（WDR/BLC）或安装遮阳罩。",
    "blurry": "画面清晰度偏低，请检查镜头焦距、表面污渍、水雾或码率过度压缩。",
    "missing_frames": "部分抽样帧文件不存在，请核对抽帧任务与存储同步状态。",
    "timestamp_anomaly": "帧时间戳不单调或出现异常跳变，请核对摄像头 NTP 校时与录像封装时间基准。",
}

def _frame_timestamp_seconds(frame: dict[str, Any]) -> float | None:
    elapsed = frame.get("source_elapsed_seconds")
    if elapsed is not None:
        try:
            val = float(elapsed)
            if math.isfinite(val):
                return val
        except (TypeError, ValueError):
            pass
    ts = frame.get("timestamp")
    if ts:
        try:
            return parse_time(str(ts)).timestamp()
        except (TypeError, ValueError):
            pass
    return None


def _check_timestamps(frames: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    times = [t for t in (_frame_timestamp_seconds(f) for f in frames) if t is not None]
    if len(times) < 2:
        return [], {"checked_timestamps": len(times), "non_monotonic_count": 0, "gap_anomaly_count": 0}
    deltas = [times[i] - times[i - 1] for i in range(1, len(times))]
    non_monotonic = sum(1 for d in deltas if d < -1e-3)
    positive = sorted(d for d in deltas if d > 1e-3)
    gap_anomalies = 0
    if len(positive) >= 2:
        median = positive[len(positive) // 2]
        gap_limit = max(60.0, median * 5.0)
        gap_anomalies = sum(1 for d in deltas if d > gap_limit)
    issues: list[dict[str, Any]] = []
    if non_monotonic > 0 or gap_anomalies > 0:
        issues.append({
            "type": "timestamp_anomaly",
            "confidence": 0.9,
            "reason": f"non_monotonic={non_monotonic}, gap_anomalies={gap_anomalies}",
        })
    return issues, {
        "checked_timestamps": len(times),
        "non_monotonic_count": non_monotonic,
        "gap_anomaly_count": gap_anomalies,
    }


def _evaluate_frames_pixel_quality(frames: list[dict[str, Any]], thresholds: dict[str, float]) -> dict[str, Any]:
    ts_issues, ts_metrics = _check_timestamps(frames)
    image_uris = [str(f.get("image_uri") or "") for f in frames if isinstance(f, dict)]
    has_file_refs = any(bool(u.strip()) for u in image_uris)

    if not has_file_refs:
        score = max(0, 100 - sum(ISSUE_PENALTIES.get(i["type"], 15) for i in ts_issues))
        status = "degraded" if ts_issues else "ok"
        return {
            "health_status": status,
            "health_score": score,
            "issues": ts_issues,
            "metrics": {"frames_total": len(frames), "frames_analyzed": 0, **ts_metrics},
            "recommendations": [ISSUE_RECOMMENDATIONS[i["type"]] for i in ts_issues if i["type"] in ISSUE_RECOMMENDATIONS],
        }

    try:
        import cv2
        import numpy as np
    except ModuleNotFoundError:
        return {
            "health_status": "degraded" if ts_issues else "ok",
            "health_score": max(0, 100 - sum(ISSUE_PENALTIES.get(i["type"], 15) for i in ts_issues)),
            "issues": ts_issues,
            "metrics": {"frames_total": len(frames), "frames_analyzed": 0, "pixel_check_skipped": "opencv_missing", **ts_metrics},
            "recommendations": [ISSUE_RECOMMENDATIONS[i["type"]] for i in ts_issues if i["type"] in ISSUE_RECOMMENDATIONS],
        }

    missing_count = 0
    unreadable_count = 0
    luma_means: list[float] = []
    lap_vars: list[float] = []
    edge_ratios: list[float] = []
    pair_diffs: list[float] = []
    black_frames = 0
    overexposed_frames = 0
    blurry_frames = 0
    occluded_frames = 0
    prev_gray = None

    for uri in image_uris:
        if not uri.strip():
            missing_count += 1
            continue
        p = Path(uri.removeprefix("file://"))
        if not p.exists():
            missing_count += 1
            continue
        img = cv2.imread(str(p))
        if img is None or img.size == 0:
            unreadable_count += 1
            continue
        gray = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
        mean_luma = float(gray.mean())
        dark_ratio = float((gray < 20).mean())
        bright_ratio = float((gray > 245).mean())
        lap_var = float(cv2.Laplacian(gray, cv2.CV_64F).var())
        edge_ratio = float((cv2.Canny(gray, 50, 150) > 0).mean())

        luma_means.append(mean_luma)
        lap_vars.append(lap_var)
        edge_ratios.append(edge_ratio)

        is_black = mean_luma < thresholds["black_mean_luma"] or dark_ratio >= thresholds["black_dark_ratio"]
        is_overexposed = mean_luma > thresholds["overexposed_mean_luma"] or bright_ratio >= thresholds["overexposed_bright_ratio"]
        if is_black:
            black_frames += 1
        elif is_overexposed:
            overexposed_frames += 1

        if not is_black and lap_var < thresholds["blur_laplacian_var"]:
            blurry_frames += 1

        # 4x4 grid block std check for lens occlusion / uniform obstruction
        gh, gw = gray.shape[:2]
        if not is_black and gh >= 16 and gw >= 16:
            low_std_blocks = 0
            bh, bw = gh // 4, gw // 4
            for r in range(4):
                for c in range(4):
                    patch = gray[r * bh:(r + 1) * bh, c * bw:(c + 1) * bw]
                    if float(patch.std()) < thresholds["occluded_block_std"]:
                        low_std_blocks += 1
            if (low_std_blocks / 16.0) >= thresholds["occluded_low_std_ratio"] and edge_ratio < thresholds["occluded_edge_ratio"]:
                occluded_frames += 1

        if prev_gray is not None:
            if prev_gray.shape != gray.shape:
                cmp_gray = cv2.resize(gray, (prev_gray.shape[1], prev_gray.shape[0]))
            else:
                cmp_gray = gray
            diff = float(np.abs(cmp_gray.astype(np.float32) - prev_gray.astype(np.float32)).mean())
            pair_diffs.append(diff)
        prev_gray = gray

    analyzed = len(luma_means)
    issues: list[dict[str, Any]] = list(ts_issues)

    if analyzed == 0:
        issues.append({
            "type": "unreadable_frames",
            "confidence": 1.0,
            "reason": f"no readable frames (missing={missing_count}, unreadable={unreadable_count})",
        })
        return {
            "health_status": "offline",
            "health_score": 0,
            "issues": issues,
            "metrics": {
                "frames_total": len(frames),
                "frames_analyzed": 0,
                "missing_frames": missing_count,
                "unreadable_frames": unreadable_count,
                **ts_metrics,
            },
            "recommendations": [ISSUE_RECOMMENDATIONS["unreadable_frames"]],
        }

    if missing_count > 0 or unreadable_count > 0:
        issues.append({
            "type": "missing_frames",
            "confidence": 0.95,
            "reason": f"{missing_count} missing and {unreadable_count} unreadable out of {len(frames)} frames",
        })

    if black_frames / analyzed >= 0.5:
        issues.append({
            "type": "black_screen",
            "confidence": round(min(1.0, 0.7 + 0.3 * (black_frames / analyzed)), 3),
            "reason": f"{black_frames}/{analyzed} frames are black/dark (mean_luma={round(sum(luma_means)/analyzed, 2)})",
        })

    if overexposed_frames / analyzed >= 0.5:
        issues.append({
            "type": "overexposed",
            "confidence": round(min(1.0, 0.7 + 0.3 * (overexposed_frames / analyzed)), 3),
            "reason": f"{overexposed_frames}/{analyzed} frames are overexposed (mean_luma={round(sum(luma_means)/analyzed, 2)})",
        })

    if occluded_frames / analyzed >= 0.5:
        issues.append({
            "type": "occluded",
            "confidence": round(min(1.0, 0.65 + 0.35 * (occluded_frames / analyzed)), 3),
            "reason": f"{occluded_frames}/{analyzed} frames show large low-texture occlusion (mean_edge_ratio={round(sum(edge_ratios)/analyzed, 4)})",
        })

    if blurry_frames / analyzed >= 0.6 and occluded_frames / analyzed < 0.5:
        issues.append({
            "type": "blurry",
            "confidence": round(min(1.0, 0.65 + 0.35 * (blurry_frames / analyzed)), 3),
            "reason": f"{blurry_frames}/{analyzed} frames have low sharpness (mean_laplacian_var={round(sum(lap_vars)/analyzed, 2)})",
        })

    frozen_pairs = sum(1 for d in pair_diffs if d < thresholds["frozen_diff_threshold"])
    if len(pair_diffs) >= 2 and (frozen_pairs / len(pair_diffs)) >= thresholds["frozen_pair_ratio"] and black_frames < analyzed:
        issues.append({
            "type": "frozen",
            "confidence": round(min(1.0, 0.75 + 0.25 * (frozen_pairs / len(pair_diffs))), 3),
            "reason": f"{frozen_pairs}/{len(pair_diffs)} consecutive frame pairs are nearly identical (mean_diff={round(sum(pair_diffs)/len(pair_diffs), 4)})",
        })

    penalty = sum(ISSUE_PENALTIES.get(item["type"], 20) for item in issues)
    score = max(0, 100 - penalty)
    if black_frames == analyzed:
        status = "offline"
        score = min(score, 10)
    elif issues:
        status = "degraded"
    else:
        status = "ok"

    recs: list[str] = []
    for item in issues:
        rec = ISSUE_RECOMMENDATIONS.get(item["type"])
        if rec and rec not in recs:
            recs.append(rec)

    return {
        "health_status": status,
        "health_score": score,
        "issues": issues,
        "metrics": {
            "frames_total": len(frames),
            "frames_analyzed": analyzed,
            "missing_frames": missing_count,
            "unreadable_frames": unreadable_count,
            "mean_luma": round(sum(luma_means) / analyzed, 2),
            "mean_laplacian_var": round(sum(lap_vars) / analyzed, 2),
            "mean_edge_ratio": round(sum(edge_ratios) / analyzed, 4),
            "mean_frame_diff": round(sum(pair_diffs) / len(pair_diffs), 3) if pair_diffs else None,
            "black_frames": black_frames,
            "overexposed_frames": overexposed_frames,
            "blurry_frames": blurry_frames,
            "occluded_frames": occluded_frames,
            "frozen_pairs": frozen_pairs,
            **ts_metrics,
        },
        "recommendations": recs,
    }


def main() -> int:
    p = argparse.ArgumentParser(description="Check camera health from sampled frames or an override.")
    p.add_argument("--input", help="Optional JSON payload; CLI flags override matching fields.")
    p.add_argument("--frames-json")
    p.add_argument("--camera-id")
    p.add_argument("--health-status")
    p.add_argument("--config")
    p.add_argument("--output")
    args = p.parse_args()
    input_data = load_input(args.input)
    config = load_config(args.config)
    camera_id = args.camera_id or input_value(input_data, "camera_id", default="CAM_DEERFLOW_001")
    frames = load_list(args.frames_json, "frames") if args.frames_json else input_list(input_data, "frames")
    forced = (
        args.health_status
        or input_value(input_data, "health_status")
        or input_dict(input_data, "camera_health").get("health_status")
        or config.get("camera_health", {}).get(camera_id)
    )
    thresholds = dict(DEFAULT_HEALTH_THRESHOLDS)
    custom_thresholds = config.get("camera_health_thresholds")
    if isinstance(custom_thresholds, dict):
        for k, v in custom_thresholds.items():
            if k in thresholds:
                try:
                    thresholds[k] = float(v)
                except (TypeError, ValueError):
                    pass

    if not frames and forced != "ok":
        data = {
            "camera_id": camera_id,
            "health_status": "unavailable",
            "health_score": 0,
            "issues": [{"type": "offline", "confidence": 1.0, "reason": "no frames available"}],
            "recommendations": [ISSUE_RECOMMENDATIONS["offline"]],
        }
    elif forced and forced != "ok":
        data = {
            "camera_id": camera_id,
            "health_status": forced,
            "health_score": 55 if forced == "degraded" else 0,
            "issues": [{"type": forced, "confidence": 0.9, "reason": "configured health override"}],
            "recommendations": [ISSUE_RECOMMENDATIONS.get(forced, "请排查摄像头状态与画面质量。")],
        }
    elif forced == "ok":
        data = {
            "camera_id": camera_id,
            "health_status": "ok",
            "health_score": 100,
            "issues": [],
            "recommendations": [],
        }
    else:
        eval_result = _evaluate_frames_pixel_quality(frames, thresholds)
        data = {"camera_id": camera_id, **eval_result}
    return emit(success(SKILL, data), args.output)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SkillInputError as exc:
        raise SystemExit(emit(failed(SKILL, exc.code, exc.message), argv_output()))
