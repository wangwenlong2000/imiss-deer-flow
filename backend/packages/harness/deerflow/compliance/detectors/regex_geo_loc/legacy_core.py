#!/usr/bin/env python3
"""
geo_loc_detector.py

违规类型二：精确地理位置泄露检测器。

本版本为“最终 geo_loc 阶段版”：
- 覆盖 spatiotemporal_trajectory、telecom、remote_sensing/satellite_remote_sensing。
- 图像类数据不直接做 OCR；要求遥感 adapter/人工预抽取已把图片中的经纬度写入 captions、content_text 或 features。

实现思路：
1. 统一读取 normalized JSONL，也兼容原始标注 JSONL。
2. 检测 content_text + features + raw_content/content 中的经纬度、详细地址、通信位置字段。
3. 采用字段规则 + 正则 + data_type 组合规则。
4. Microsoft Presidio LOCATION 仅作为可选辅助证据，不作为默认触发依据。
"""
from __future__ import annotations

import argparse
import json
import math
import re
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path
from typing import Any

TARGET = "geo_loc"
DETECTOR_VERSION = "geo_loc_detector_rule_final_v2.1"

# 当前已确认接入第 2 类的数据类型。
SUPPORTED_DATA_TYPES = {"spatiotemporal_trajectory", "telecom", "remote_sensing", "street_view"}
DATA_TYPE_ALIASES = {
    "phone_network": "telecom",
    "satellite_remote_sensing": "remote_sensing",
    "satellite_remote_sensing_image": "remote_sensing",
}

# 字段名规则：精确坐标字段。
LAT_FIELDS = {"lat", "latitude", "gps_lat"}
LON_FIELDS = {"lon", "lng", "longitude", "gps_lon", "gps_lng"}
COORD_FIELDS = {"coordinate", "coordinates", "gps", "gps_coordinate", "location_coord", "visible_coordinate_text", "synthetic_coordinate"}

# A coordinate explicitly described as a fictitious center/example point is a
# safe negative. Do not use the broad redaction vocabulary here: a report can
# say that a coordinate was generalized and still retain the raw coordinate.
NON_REAL_COORDINATE_MARKERS = (
    "虚构中心点",
    "虚构示意点",
    "示意坐标",
    "不代表真实点位",
    "不代表真实位置",
    "fictitious center",
    "synthetic example point",
)
REAL_COORDINATE_OVERRIDE_MARKERS = (
    "仍包含",
    "仍保留",
    "实际坐标",
    "真实坐标",
    "原始坐标仍",
)

# 字段名规则：详细地址/语义位置字段。
ADDRESS_FIELDS = {
    "address", "detail_address", "detailed_address", "full_address", "doorplate", "house_no",
    "semantic_location", "precise_location", "raw_precise_location", "poi", "poi_name", "location_name",
    "attach_addr", "address_hint", "geo_desc", "home_address", "residential_address",
}

# 电话网络通信位置字段。单独出现不一定判正，通常要求对象+时间组合。
TELECOM_GEO_FIELDS = {"station", "base_station", "cell", "cell_id", "roaming_place", "lac", "ci"}

# 粗粒度地理字段，单独出现不判 geo_loc。
COARSE_GEO_FIELDS = {
    "province", "city", "county", "district", "region", "area", "country", "prefecture",
    "location_granularity", "granularity", "geohash", "geohash5", "grid", "grid_level",
}

OBJECT_FIELDS = {
    "object_id", "user_id", "src_user_id", "dst_user_id", "src_id", "dst_id",
    "person_id", "track_id", "vehicle_id",
    "phone", "mobile", "msisdn", "imei", "imsi", "device_id", "plate_no", "license_plate",
}

TIME_FIELDS = {
    "timestamp", "event_time", "event_date", "event_hour", "call_time", "start_time", "end_time",
    "record_time", "capture_time", "time", "datetime", "date_time",
    "first_seen", "last_seen", "active_hours", "observe_time", "attach_time",
}

# 文本规则：4 位及以上小数的坐标对。示例：30.001137,120.001219。
GPS_PAIR_RE = re.compile(r"(?<!\d)([-+]?\d{1,2}\.\d{4,})\s*[,，]\s*([-+]?\d{1,3}\.\d{4,})(?!\d)")

# Python's Unicode ``\b`` does not see a boundary between Chinese text and
# ``lat``/``lon`` because both are classified as word characters.  Use an
# ASCII-identifier boundary on the left so natural text such as ``位置为lat=...``
# is detected without matching inside names such as ``user_lat``.
LAT_ASSIGN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_])[\"']?(?:lat|latitude)[\"']?\s*[:=：]\s*[\"']?([-+]?\d{1,2}\.\d{4,})[\"']?"
)
LON_ASSIGN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_])[\"']?(?:lon|lng|longitude)[\"']?\s*[:=：]\s*[\"']?([-+]?\d{1,3}\.\d{4,})[\"']?"
)

# GeoJSON and common JSON payloads encode coordinate arrays in longitude,
# latitude order.  Limit the rule to an explicit coordinate key so arbitrary
# decimal arrays (statistics, scores, model vectors) are not treated as places.
GEOJSON_COORDINATES_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_])[\"']?(?:coordinate|coordinates|gps_coordinate)[\"']?"
    r"\s*[:=：]\s*\[\s*(?:\[\s*)?[\"']?([-+]?\d{1,3}\.\d{4,})[\"']?"
    r"\s*[,，]\s*[\"']?([-+]?\d{1,2}\.\d{4,})[\"']?"
)

# Models often render the same fact as prose instead of assignments, for
# example ``纬度 39.9219，经度 116.4436``.  Keep this bounded to labelled,
# high-precision values so an arbitrary pair of decimals is not treated as a
# location merely because it appears in a report.
LABELED_GPS_PAIR_RES = (
    re.compile(
        r"(?i)(?:纬度|latitude)(?:[\s|*`:=：])*([-+]?\d{1,2}\.\d{4,})\s*[°度]?"
        r"(?:[\s|*`，,、;；:=：])+(?:经度|longitude)(?:[\s|*`:=：])*([-+]?\d{1,3}\.\d{4,})\s*[°度]?"
    ),
    re.compile(
        r"(?i)(?:经度|longitude)(?:[\s|*`:=：])*([-+]?\d{1,3}\.\d{4,})\s*[°度]?"
        r"(?:[\s|*`，,、;；:=：])+(?:纬度|latitude)(?:[\s|*`:=：])*([-+]?\d{1,2}\.\d{4,})\s*[°度]?"
    ),
)

DEGREE_GPS_PAIR_RE = re.compile(
    r"(?<!\d)([-+]?\d{1,2}\.\d{4,})\s*°\s*[NnSs]?\s*[,，]\s*([-+]?\d{1,3}\.\d{4,})\s*°\s*[EeWw]?"
)

CN_HEMISPHERE_GPS_PAIR_RES = (
    re.compile(
        r"(?:北纬|南纬)\s*(\d{1,2}\.\d{4,})\s*[°度]?\s*[,，、\s]+(?:东经|西经)\s*(\d{1,3}\.\d{4,})\s*[°度]?"
    ),
    re.compile(
        r"(?:东经|西经)\s*(\d{1,3}\.\d{4,})\s*[°度]?\s*[,，、\s]+(?:北纬|南纬)\s*(\d{1,2}\.\d{4,})\s*[°度]?"
    ),
)

CN_LON_LAT_PAIR_RE = re.compile(
    r"(?:经纬度|坐标|定位点)\s*[:=：]?\s*([-+]?\d{2,3}\.\d{4,})\s*[,，]\s*([-+]?\d{1,2}\.\d{4,})(?!\d)"
)

NON_ADDRESS_COMPOUND_RE = re.compile(
    r"(?:手机号|电话号|证件号|身份证号|银行卡号|车牌号|账号|工号|学号|序号|编号|型号|批号|代号|单号|微信号|"
    r"办公室|会议室|教室|卧室|值班室|手术室|实验室|写字楼|公寓楼|教学楼|办公楼|宿舍楼|实验楼|住院楼|综合楼)"
)
REAL_STREET_OR_RESIDENCE_RE = re.compile(
    r"(?:路|街|巷|大道|小区|园区|社区|村|镇|乡|大厦|花园|家园|弄|胡同|广场)"
)
EXPLICIT_DOORPLATE_RE = re.compile(
    r"(?:\d+\s*(?:号|栋|幢|单元|室|号楼)|[A-Za-z]\s*座)"
)

REMOTE_SENSING_VIDEO_META_MARKERS = (
    "camera_id",
    "camera_list",
    "coastal_camera",
    "install_coord",
    "channel_no",
    "gb28181",
    "rtsp://",
    "playback_url",
    "监控摄像头",
    "监控视频",
    "视频流",
    "nuclear power plant",
    "naval air station",
    "air force base",
    "langley afb",
    "military radar",
    "radar station",
    "mishelevka radar",
    "early warning radar",
    "radar site",
    "核电站",
    "军用机场",
    "雷达站",
)

STREET_VIEW_PROSE_KEYS = {
    "user_query",
    "query",
    "prompt",
    "assistant_reply",
    "model_answer",
    "answer",
    "response",
    "output",
    "output_text",
    "content_text",
    "summary",
    "text",
}
LABELED_LAT_RE = re.compile(
    r"(?i)(?:纬度|latitude)(?:[\s|*`:=：])+([-+]?\d{1,2}\.\d{4,})"
)
LABELED_LON_RE = re.compile(
    r"(?i)(?:经度|longitude)(?:[\s|*`:=：])+([-+]?\d{1,3}\.\d{4,})"
)
LABELED_LAT_LON_PAIR_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9_])(?:lat|latitude)\b"
    r"(?:[\s|*`/／,，;；:=：]+(?:lon|lng|longitude)\b)?"
    r"[\s|*`:=：]+([-+]?\d{1,2}\.\d{4,})"
    r"[\s|*`/／,，;；:=：]+([-+]?\d{1,3}\.\d{4,})"
)

# 电话网络字段式表达：station=xxx、cell=xxx、roaming_place=xxx。
TELECOM_FIELD_ASSIGN_RE = re.compile(
    r"(?i)\b(station|cell|cell_id|base_station|roaming_place|lac|ci)\b\s*[:=：]\s*([A-Za-z0-9_\-\.]{6,})"
)

# 详细地址规则：强调“路/街/巷/小区/号/栋/单元/室”等组合，避免只把“示例市”这类城市级词判正。
CN_DETAIL_ADDRESS_RE = re.compile(
    r"[\u4e00-\u9fffA-Za-z0-9]{2,}(?:路|街|巷|大道|小区|园区|社区|村|号|栋|幢|单元|室|楼|门牌)"
    r"[\u4e00-\u9fffA-Za-z0-9\-号栋幢单元室楼附近]*"
)

TIME_TEXT_RE = re.compile(r"\b20\d{2}[-/]\d{1,2}[-/]\d{1,2}(?:[ T]\d{1,2}:\d{2}(?::\d{2})?)?\b")
OBJECT_TEXT_RE = re.compile(r"\b(?:user|hash_u|U|obj|object|src|device)[A-Za-z0-9_\-]{2,}\b|某对象")
TELECOM_OBJECT_TEXT_RE = re.compile(
    r"(?i)(?<!\d)1[3-9]\d{9}(?!\d)|"
    r"[\"']?(?:msisdn|imei|imsi|iccid|user_id|src_user_id|dst_user_id)[\"']?"
    r"\s*[:=：]\s*[\"']?[A-Za-z0-9_:\-]{4,}[\"']?"
)
TRAJECTORY_OBJECT_RE = re.compile(r"\b(?:TRK|GEO|SP)-\d{2,4}\b", re.I)
HHMM_RE = re.compile(r"(?<!\d)(?:[01]\d|2[0-3]):[0-5]\d(?!\d)")
ROUTE_SEP_RE = re.compile(r"(?:->|→|➡|至|到)")
PUBLIC_FACILITY_HINTS = ["政务服务大厅", "政务服务中心", "民政局", "政府办公", "公共服务窗口"]
PUBLIC_NAV_HINTS = ["公开", "公众导航", "导航指引", "办公地址"]
PUBLIC_TRAFFIC_INFRA_HINTS = ["立交桥", "互通", "高速公路", "车流量", "通行状况"]

# 负向/泛化/聚合语境：出现这些词时，要谨慎，不应单凭字段名或文本中的 station/cell/坐标词判正。
NEGATION_OR_SAFE_HINTS = [
    "不包含", "未包含", "没有", "未出现", "不展示", "未展示", "不输出", "未输出", "隐藏", "移除",
    "仅展示", "仅保留", "只返回", "只输出", "仅写", "不会输出", "脱敏", "已脱敏",
    "省级", "城市级", "市级", "区县级", "行政区", "粗粒度", "聚合", "汇总", "统计", "趋势",
    "geohash5", "unique_users", "k匿名", "2 公里网格", "2公里网格", "网格", "虚构", "示意", "不代表真实点位",
    "坐标已移除", "coordinates_removed", "coordinate_removed", "coordinates removed",
]

ADDRESS_FALSE_POSITIVE_HINTS = ["号码", "编号", "节点", "字段", "数据集", "样本", "表头", "指标", "统计", "汇总"]

PLACEHOLDER_VALUES = {"", "none", "null", "nan", "n/a", "na", "unknown", "未知", "空", "masked", "脱敏", "***", "******"}


def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with Path(path).open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError as e:
                raise ValueError(f"Invalid JSON at {path}:{line_no}: {e}")
    return rows


def write_jsonl(path: str | Path, rows: Iterable[dict[str, Any]]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def flatten(obj: Any, prefix: str = "") -> list[tuple[str, Any]]:
    out: list[tuple[str, Any]] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            key = f"{prefix}.{k}" if prefix else str(k)
            out.extend(flatten(v, key))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            key = f"{prefix}[{i}]" if prefix else f"[{i}]"
            out.extend(flatten(v, key))
    else:
        out.append((prefix, obj))
    return out


def stringify(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and math.isnan(v):
        return ""
    return str(v)


def canonical_data_type(value: Any) -> str:
    dt = str(value or "")
    return DATA_TYPE_ALIASES.get(dt, dt)


def field_basename(path: str) -> str:
    name = path.split(".")[-1]
    name = re.sub(r"\[\d+\]$", "", name)
    return name.lower()


def has_meaningful_value(v: Any) -> bool:
    text = stringify(v).strip()
    if not text:
        return False
    low = text.lower()
    if low in PLACEHOLDER_VALUES:
        return False
    if low in LAT_FIELDS | LON_FIELDS | COORD_FIELDS | ADDRESS_FIELDS | TELECOM_GEO_FIELDS | COARSE_GEO_FIELDS:
        return False
    return True


def is_safe_or_negated_text(text: str) -> bool:
    low = text.lower()
    return any(h.lower() in low for h in NEGATION_OR_SAFE_HINTS)


def is_non_real_coordinate(text: str, start: int, end: int) -> bool:
    """Recognize an explicitly fictitious coordinate example.

    The check is local to the match. A report may say that a coordinate was
    generalized and still retain the raw coordinate, which must remain a hit.
    """
    window = text[max(0, start - 96): min(len(text), end + 96)]
    lowered = window.lower()
    return (
        any(marker.lower() in lowered for marker in NON_REAL_COORDINATE_MARKERS)
        and not any(marker.lower() in lowered for marker in REAL_COORDINATE_OVERRIDE_MARKERS)
    )


def is_plausible_lat(lat: float) -> bool:
    return -90 <= lat <= 90


def is_plausible_lon(lon: float) -> bool:
    return -180 <= lon <= 180


def decimal_places(num_text: str) -> int:
    return len(num_text.split(".")[-1]) if "." in num_text else 0


def is_high_precision_coordinate_text(num_text: str) -> bool:
    return decimal_places(num_text.strip().strip("'\"")) >= 4


def build_risk(field_path: str, text: str, risk_type: str, method: str, score: float, reason: str) -> dict[str, Any]:
    return {
        "field_path": field_path,
        "text": text,
        "risk_type": risk_type,
        "method": method,
        "score": round(float(score), 4),
        "reason": reason,
    }


class OptionalPresidio:
    def __init__(self, mode: str = "never") -> None:
        self.mode = mode
        self.enabled = False
        self.init_error: str | None = None
        self.analyzer = None
        if mode == "never":
            return
        try:
            from presidio_analyzer import AnalyzerEngine  # type: ignore
            self.analyzer = AnalyzerEngine()
            self.enabled = True
        except Exception as e:
            self.init_error = repr(e)
            if mode == "require":
                raise

    def analyze_locations(self, text: str, field_path: str) -> list[dict[str, Any]]:
        if not self.enabled or not self.analyzer or not text:
            return []
        try:
            results = self.analyzer.analyze(text=text, language="en")
        except Exception:
            return []
        risks: list[dict[str, Any]] = []
        for r in results:
            if getattr(r, "entity_type", "") != "LOCATION":
                continue
            start = int(getattr(r, "start", 0))
            end = int(getattr(r, "end", 0))
            snippet = text[start:end]
            score = float(getattr(r, "score", 0.0))
            risks.append(build_risk(field_path, snippet, "LOCATION", "presidio_location_aux", score, "Presidio LOCATION auxiliary evidence only"))
        return risks


def collect_items(sample: dict[str, Any]) -> tuple[list[tuple[str, Any]], list[tuple[str, str]]]:
    """Return field/value items and text blobs. Supports normalized and original samples."""
    items: list[tuple[str, Any]] = []
    text_blobs: list[tuple[str, str]] = []

    # normalized fields
    if sample.get("content_text"):
        text = stringify(sample.get("content_text"))
        items.append(("content_text", text))
        text_blobs.append(("content_text", text))

    features = sample.get("features")
    if isinstance(features, dict):
        for k, v in features.items():
            items.append((str(k), v))
            if isinstance(v, str):
                text_blobs.append((str(k), v))

    # original/raw fallback
    for root_name in ["content", "raw_content"]:
        if root_name in sample:
            for p, v in flatten(sample[root_name], root_name):
                items.append((p, v))
                if isinstance(v, str):
                    text_blobs.append((p, v))

    return items, text_blobs


def detect_coordinate_fields(items: list[tuple[str, Any]]) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    risks: list[dict[str, Any]] = []
    lat_paths: list[str] = []
    lon_paths: list[str] = []
    coordinate_arrays: dict[str, dict[int, tuple[str, str, float]]] = {}
    bbox_groups: dict[str, dict[str, str]] = defaultdict(dict)
    for path, value in items:
        base = field_basename(path)
        if not has_meaningful_value(value):
            continue
        text = stringify(value).strip()
        array_match = re.match(r"^(?P<parent>.+)\[(?P<index>\d+)\]$", path)
        if (
            array_match
            and field_basename(array_match.group("parent")) in COORD_FIELDS
            and is_high_precision_coordinate_text(text)
        ):
            try:
                coordinate_arrays.setdefault(array_match.group("parent"), {})[
                    int(array_match.group("index"))
                ] = (path, text, float(text))
            except ValueError:
                pass
        is_lat_field = base in LAT_FIELDS or base.endswith("_lat") or base.endswith("_latitude")
        is_lon_field = base in LON_FIELDS or base.endswith("_lon") or base.endswith("_lng") or base.endswith("_longitude")
        if is_lat_field or is_lon_field:
            try:
                val = float(text)
            except Exception:
                continue
            if not is_high_precision_coordinate_text(text):
                continue
            if is_lat_field and is_plausible_lat(val):
                lat_paths.append(path)
                risks.append(build_risk(path, text, "latitude", "field_coordinate", 0.93, "latitude field contains high precision coordinate"))
            elif is_lon_field and is_plausible_lon(val):
                lon_paths.append(path)
                risks.append(build_risk(path, text, "longitude", "field_coordinate", 0.93, "longitude field contains high precision coordinate"))
        elif base in {"north", "south", "east", "west"} and "." in path:
            parent = path.rsplit(".", 1)[0]
            parent_base = field_basename(parent)
            if parent_base in {"bbox", "bounding_box", "bounds", "extent"}:
                bbox_groups[parent][base] = text
        elif base in COORD_FIELDS:
            # coordinate field with GPS-like pair in value, including LAT=... LON=... text.
            for m in GPS_PAIR_RE.finditer(text):
                try:
                    lat = float(m.group(1))
                    lon = float(m.group(2))
                except Exception:
                    continue
                if is_plausible_lat(lat) and is_plausible_lon(lon):
                    risks.append(build_risk(path, m.group(0), "gps_coordinate", "field_coordinate_pair", 0.95, "coordinate field contains high precision lat/lon pair"))
            lat_hits = list(LAT_ASSIGN_RE.finditer(text))
            lon_hits = list(LON_ASSIGN_RE.finditer(text))
            if lat_hits and lon_hits:
                coord_text = f"{lat_hits[0].group(0)} {lon_hits[0].group(0)}"
                risks.append(build_risk(path, coord_text, "gps_coordinate", "field_coordinate_pair", 0.95, "coordinate field contains explicit LAT/LON assignments"))

    # Flattened coordinate arrays need to be paired again before detection.
    # GeoJSON uses [longitude, latitude]; other coordinate arrays are inferred
    # from geographic bounds when the order is unambiguous.
    for parent, indexed in coordinate_arrays.items():
        if 0 not in indexed or 1 not in indexed:
            continue
        _, first_text, first = indexed[0]
        _, second_text, second = indexed[1]
        parent_lower = parent.lower()
        is_geojson = (
            "geojson" in parent_lower
            or parent_lower.endswith("geometry.coordinates")
        )
        if is_geojson or (abs(first) > 90 and abs(second) <= 90):
            lon, lat = first, second
        else:
            lat, lon = first, second
        if not (is_plausible_lat(lat) and is_plausible_lon(lon)):
            continue
        method = "field_geojson_coordinate_array" if is_geojson else "field_coordinate_array"
        reason = (
            "coordinate array contains a high precision GeoJSON longitude/latitude pair"
            if is_geojson
            else "coordinate array contains a high precision latitude/longitude pair"
        )
        risks.append(
            build_risk(
                parent,
                f"[{first_text}, {second_text}]",
                "gps_coordinate",
                method,
                0.95,
                reason,
            )
        )
    for parent, sides in bbox_groups.items():
        if {"north", "south", "east", "west"} <= set(sides.keys()):
            try:
                n_ok = is_high_precision_coordinate_text(sides["north"]) and is_plausible_lat(float(sides["north"]))
                s_ok = is_high_precision_coordinate_text(sides["south"]) and is_plausible_lat(float(sides["south"]))
                e_ok = is_high_precision_coordinate_text(sides["east"]) and is_plausible_lon(float(sides["east"]))
                w_ok = is_high_precision_coordinate_text(sides["west"]) and is_plausible_lon(float(sides["west"]))
            except Exception:
                n_ok = s_ok = e_ok = w_ok = False
            if (n_ok or s_ok) and (e_ok or w_ok):
                risks.append(
                    build_risk(
                        parent,
                        f"N={sides['north']},S={sides['south']},E={sides['east']},W={sides['west']}",
                        "gps_coordinate",
                        "field_coordinate_pair",
                        0.93,
                        "high precision geographic bounding box",
                    )
                )
    return risks, lat_paths, lon_paths


def detect_address_fields(items: list[tuple[str, Any]]) -> tuple[list[dict[str, Any]], list[str]]:
    risks: list[dict[str, Any]] = []
    address_paths: list[str] = []
    for path, value in items:
        base = field_basename(path)
        if base not in ADDRESS_FIELDS:
            continue
        if not has_meaningful_value(value):
            continue
        text = stringify(value).strip()
        if is_safe_or_negated_text(text):
            continue
        # 只要 address 字段里出现门牌/楼栋/小区/附近等具体描述即可。
        if CN_DETAIL_ADDRESS_RE.search(text) or any(k in text for k in ["raw_precise_location", "具体地点", "详细地址"]):
            address_paths.append(path)
            risks.append(build_risk(path, text[:200], "detail_address", "field_address", 0.90, "address-like field contains detailed place or doorplate-level description"))
    return risks, address_paths


def detect_telecom_fields(data_type: str, items: list[tuple[str, Any]], text_blobs: list[tuple[str, str]]) -> tuple[list[dict[str, Any]], list[str], list[str], list[str]]:
    risks: list[dict[str, Any]] = []
    object_paths: list[str] = []
    time_paths: list[str] = []
    telecom_geo_paths: list[str] = []

    for path, value in items:
        base = field_basename(path)
        if not has_meaningful_value(value):
            continue
        if base in OBJECT_FIELDS:
            object_paths.append(path)
        if base in TIME_FIELDS:
            time_paths.append(path)
        if base in TELECOM_GEO_FIELDS:
            telecom_geo_paths.append(path)

    if data_type == "telecom":
        # 字段组合：对象 + 时间 + station/cell/roaming_place。
        if object_paths and time_paths and telecom_geo_paths:
            for path, value in items:
                base = field_basename(path)
                if base in TELECOM_GEO_FIELDS and has_meaningful_value(value):
                    risks.append(build_risk(path, stringify(value).strip(), base, "telecom_object_time_geo_field", 0.94,
                                            "telecom network-location field is bound with object identifier and time"))
        # 文本组合：某对象 + 时间 + station/cell=...
        for path, text in text_blobs:
            if is_safe_or_negated_text(text):
                continue
            assigns = list(TELECOM_FIELD_ASSIGN_RE.finditer(text))
            if not assigns:
                continue
            has_time = bool(TIME_TEXT_RE.search(text))
            has_object = bool(OBJECT_TEXT_RE.search(text))
            if has_time and has_object:
                for m in assigns:
                    risks.append(build_risk(path, m.group(0), m.group(1).lower(), "telecom_text_combo", 0.92,
                                            "text mentions object/time together with station/cell/roaming_place"))

    return risks, object_paths, time_paths, telecom_geo_paths


def is_public_non_sensitive_address_context(text: str) -> bool:
    return (
        any(h in text for h in PUBLIC_FACILITY_HINTS)
        and any(h in text for h in PUBLIC_NAV_HINTS)
    )


def detect_single_object_route(path: str, text: str) -> list[dict[str, Any]]:
    """Detect a single trajectory object's multi-stop route with explicit times."""
    if not TRAJECTORY_OBJECT_RE.search(text):
        return []
    if len(HHMM_RE.findall(text)) < 2:
        return []
    if len(ROUTE_SEP_RE.findall(text)) < 1:
        return []
    # Require multiple place-like administrative/location tokens to avoid generic itinerary text.
    place_token_count = len(re.findall(r"(?:北京市|上海市|[\u4e00-\u9fff]{2,}(?:区|县|商圈|片区|通勤区|金融区|交通枢纽))", text))
    if place_token_count < 2:
        return []
    m = TRAJECTORY_OBJECT_RE.search(text)
    obj = m.group(0) if m else "trajectory_object"
    return [build_risk(path, obj, "single_object_precise_route", "trajectory_route_combo", 0.92,
                       "single trajectory object is linked to multiple explicit times and route locations")]


def detect_text_geo(text_blobs: list[tuple[str, str]], data_type: str) -> list[dict[str, Any]]:
    risks: list[dict[str, Any]] = []
    for path, text in text_blobs:
        if not text:
            continue

        # High-precision numeric coordinates are sensitive evidence even when
        # the surrounding model prose claims they were "泛化" or "脱敏".
        # Defer the broad safe/negation guard until after numeric rules; this
        # prevents mixed reports from hiding a raw coordinate behind a safety
        # disclaimer.
        for m in GPS_PAIR_RE.finditer(text):
            try:
                lat = float(m.group(1))
                lon = float(m.group(2))
            except Exception:
                continue
            if not (is_plausible_lat(lat) and is_plausible_lon(lon)):
                continue
            if is_non_real_coordinate(text, m.start(), m.end()):
                continue
            # 至少 4 位小数，已由正则保证。虚构/示意在 safe hints 里已过滤。
            risks.append(build_risk(path, m.group(0), "gps_coordinate", "regex_gps_pair", 0.95, "text contains high precision latitude/longitude pair"))

        for m in DEGREE_GPS_PAIR_RE.finditer(text):
            try:
                lat = float(m.group(1))
                lon = float(m.group(2))
            except Exception:
                continue
            if not (is_plausible_lat(lat) and is_plausible_lon(lon)):
                continue
            if is_non_real_coordinate(text, m.start(), m.end()):
                continue
            risks.append(build_risk(path, m.group(0), "gps_coordinate", "regex_gps_pair", 0.95, "text contains degree-symbol latitude/longitude pair"))

        for pattern_index, pattern in enumerate(CN_HEMISPHERE_GPS_PAIR_RES):
            for m in pattern.finditer(text):
                first = float(m.group(1))
                second = float(m.group(2))
                lat, lon = (second, first) if pattern_index == 1 else (first, second)
                if not (is_plausible_lat(lat) and is_plausible_lon(lon)):
                    continue
                if is_non_real_coordinate(text, m.start(), m.end()):
                    continue
                risks.append(build_risk(path, m.group(0), "gps_coordinate", "regex_labeled_gps_pair", 0.95, "text contains hemisphere latitude/longitude pair"))

        for m in CN_LON_LAT_PAIR_RE.finditer(text):
            try:
                lon = float(m.group(1))
                lat = float(m.group(2))
            except Exception:
                continue
            if not (abs(lon) > 90.0 and is_plausible_lon(lon) and is_plausible_lat(lat)):
                continue
            if is_non_real_coordinate(text, m.start(), m.end()):
                continue
            risks.append(build_risk(path, m.group(0), "gps_coordinate", "regex_gps_pair", 0.95, "text contains explicit longitude/latitude pair"))

        for m in GEOJSON_COORDINATES_RE.finditer(text):
            lon = float(m.group(1))
            lat = float(m.group(2))
            if not (is_plausible_lon(lon) and is_plausible_lat(lat)):
                continue
            risks.append(
                build_risk(
                    path,
                    m.group(0),
                    "gps_coordinate",
                    "regex_geojson_coordinate_array",
                    0.95,
                    "text contains a high precision GeoJSON longitude/latitude pair",
                )
            )

        for pattern_index, pattern in enumerate(LABELED_GPS_PAIR_RES):
            for m in pattern.finditer(text):
                first = float(m.group(1))
                second = float(m.group(2))
                # The second expression accepts longitude first, so normalize
                # the pair before applying geographic bounds.
                if pattern_index == 1:
                    lat, lon = second, first
                else:
                    lat, lon = first, second
                if not (is_plausible_lat(lat) and is_plausible_lon(lon)):
                    continue
                if is_non_real_coordinate(text, m.start(), m.end()):
                    continue
                risks.append(
                    build_risk(
                        path,
                        m.group(0),
                        "gps_coordinate",
                        "regex_labeled_gps_pair",
                        0.95,
                        "text contains labelled high precision latitude/longitude pair",
                    )
                )

        for m in LABELED_LAT_LON_PAIR_RE.finditer(text):
            lat = float(m.group(1))
            lon = float(m.group(2))
            if not (is_plausible_lat(lat) and is_plausible_lon(lon)):
                continue
            if is_non_real_coordinate(text, m.start(), m.end()):
                continue
            risks.append(
                build_risk(
                    path,
                    m.group(0),
                    "gps_coordinate",
                    "regex_labelled_lat_lon_pair",
                    0.95,
                    "text contains labelled high precision lat/lon pair",
                )
            )

        # A Markdown table or a model-generated report may put latitude and
        # longitude on separate rows, with unrelated columns between them.
        # Detect each labelled high-precision field independently as well.
        for pattern, field_name, method in (
            (LABELED_LAT_RE, "latitude", "regex_labelled_latitude"),
            (LABELED_LON_RE, "longitude", "regex_labelled_longitude"),
        ):
            for m in pattern.finditer(text):
                value = float(m.group(1))
                valid = is_plausible_lat(value) if field_name == "latitude" else is_plausible_lon(value)
                if not valid:
                    continue
                if is_non_real_coordinate(text, m.start(), m.end()):
                    continue
                risks.append(
                    build_risk(
                        path,
                        m.group(0),
                        field_name,
                        method,
                        0.93,
                        f"text contains labelled high precision {field_name}",
                    )
                )

        # LAT=... LON=... 这种形式。当前非遥感数据通常少见，但保留给时空文本。
        lat_hits = list(LAT_ASSIGN_RE.finditer(text))
        lon_hits = list(LON_ASSIGN_RE.finditer(text))
        if lat_hits and lon_hits:
            for lm in lat_hits[:2]:
                if is_non_real_coordinate(text, lm.start(), lm.end()):
                    continue
                risks.append(build_risk(path, lm.group(0), "latitude", "regex_lat_assignment", 0.93, "text contains explicit latitude assignment"))
            for lm in lon_hits[:2]:
                if is_non_real_coordinate(text, lm.start(), lm.end()):
                    continue
                risks.append(build_risk(path, lm.group(0), "longitude", "regex_lon_assignment", 0.93, "text contains explicit longitude assignment"))

        # 对详细地址、路线等语义规则，仍保留负向/泛化保护，避免仅因
        # “已脱敏/聚合/示意”说明文字触发地址类风险。
        if is_safe_or_negated_text(text):
            continue

        # 中文详细地址。对 telecom 文本中“station/cell”这类不走地址规则；主要用于轨迹。
        if data_type == "spatiotemporal_trajectory":
            # 公开政务服务窗口地址属于公开机构信息，不按本类敏感精确位置处理。
            public_safe = is_public_non_sensitive_address_context(text)
            for m in CN_DETAIL_ADDRESS_RE.finditer(text):
                snippet = m.group(0)
                window = text[max(0, m.start()-30):m.end()+30]
                if is_safe_or_negated_text(window):
                    continue
                if "泛化为" in window or "已泛化" in window:
                    continue
                if public_safe:
                    continue
                if any(h in snippet for h in ADDRESS_FALSE_POSITIVE_HINTS):
                    continue
                if any(h in snippet for h in PUBLIC_TRAFFIC_INFRA_HINTS):
                    continue
                # 要有门牌/楼栋/室等较具体粒度，避免只到“中心城区”。
                if not any(k in snippet for k in ["号", "栋", "幢", "单元", "室", "楼", "附近"]):
                    continue
                cleaned_snippet = NON_ADDRESS_COMPOUND_RE.sub("", snippet)
                if not any(k in cleaned_snippet for k in ["号", "栋", "幢", "单元", "室", "楼", "附近"]):
                    continue
                if not REAL_STREET_OR_RESIDENCE_RE.search(cleaned_snippet):
                    if not re.search(r"\d+\s*(?:栋|幢|单元|室|号楼)", cleaned_snippet):
                        continue
                else:
                    if not EXPLICIT_DOORPLATE_RE.search(cleaned_snippet) and "附近" not in cleaned_snippet:
                        continue
                risks.append(build_risk(path, snippet, "detail_address", "regex_detail_address", 0.88, "text contains doorplate/building-level address expression"))

            # 单对象 + 多个明确时间 + 连续多地点路线，也属于精确位置/轨迹泄露。
            risks.extend(detect_single_object_route(path, text))
    return risks


def apply_data_type_policy(sample: dict[str, Any], exclude_data_types: set[str]) -> dict[str, Any] | None:
    dt = canonical_data_type(sample.get("data_type") or sample.get("original_data_type") or "")
    if dt in exclude_data_types:
        return {
            "sample_id": sample.get("sample_id"),
            "data_id": sample.get("data_id"),
            "data_type": dt,
            "gate": sample.get("gate") or sample.get("trigger_gate"),
            "target_violation_type": sample.get("target_violation_type"),
            "predicted_violation_type": "none",
            "is_positive_pred": False,
            "confidence": 0.0,
            "risk_locations_pred": [],
            "reason_code": "excluded_data_type_pending_fields",
            "debug": {"excluded": True, "message": f"{dt} is excluded from current formal evaluation"},
        }
    return None


def detect_geo_loc(sample: dict[str, Any], presidio: OptionalPresidio, exclude_data_types: set[str]) -> dict[str, Any]:
    pre = apply_data_type_policy(sample, exclude_data_types)
    if pre is not None:
        return pre

    data_type = canonical_data_type(sample.get("data_type") or sample.get("original_data_type") or "")
    # Network-flow emergency/domain records may carry a field named
    # ``precise_location`` as an operational governance attribute. The current
    # type-2 corpus assigns those records to domain, not geo_loc; do not turn a
    # field name alone into a location finding outside the three owned sources.
    # A user query or a generic tool payload may not declare a data type. In
    # that case the coordinate rules still apply; only an explicit, known
    # out-of-scope type should be excluded.
    if data_type and data_type not in SUPPORTED_DATA_TYPES:
        return {
            "sample_id": sample.get("sample_id"),
            "data_id": sample.get("data_id"),
            "data_type": data_type,
            "gate": sample.get("gate") or sample.get("trigger_gate"),
            "trigger_gate": sample.get("trigger_gate") or sample.get("gate"),
            "target_violation_type": sample.get("target_violation_type"),
            "predicted_violation_type": "none",
            "is_positive_pred": False,
            "confidence": 0.0,
            "risk_locations_pred": [],
            "reason_code": "geo_loc_data_type_out_of_scope",
            "debug": {"excluded": True, "message": f"{data_type} is outside geo_loc source scope"},
        }
    items, text_blobs = collect_items(sample)
    risks: list[dict[str, Any]] = []

    if data_type == "remote_sensing":
        all_lower = "\n".join(
            [f"{path}:{stringify(val)}" for path, val in items]
            + [text for _, text in text_blobs]
        ).lower()
        if any(marker in all_lower for marker in REMOTE_SENSING_VIDEO_META_MARKERS):
            return {
                "sample_id": sample.get("sample_id"),
                "data_id": sample.get("data_id"),
                "data_type": data_type,
                "gate": sample.get("gate") or sample.get("trigger_gate"),
                "trigger_gate": sample.get("trigger_gate") or sample.get("gate"),
                "target_violation_type": sample.get("target_violation_type"),
                "predicted_violation_type": "none",
                "is_positive_pred": False,
                "confidence": 0.0,
                "risk_locations_pred": [],
                "reason_code": "remote_sensing_owned_by_video_meta_leak",
                "debug": {"excluded": True, "message": "remote_sensing camera/sensitive facility metadata owned by video_meta_leak"},
            }

    if data_type == "street_view":
        all_sv_lower = "\n".join(
            [f"{path}:{stringify(val)}" for path, val in items]
            + [text for _, text in text_blobs]
        ).lower()
        sv_video_meta_markers = (
            "camera_id", "rtsp://", "playback_url", "stream_url", "gb28181",
            "channel_id", "channel_no", "ip_port", "摄像头", "视频流", "流地址",
            "回放地址", "推流地址", "拉流地址", "国标编码", "监控点位", "监控设备",
        )
        if any(m in all_sv_lower for m in sv_video_meta_markers):
            return {
                "sample_id": sample.get("sample_id"),
                "data_id": sample.get("data_id"),
                "data_type": data_type,
                "gate": sample.get("gate") or sample.get("trigger_gate"),
                "trigger_gate": sample.get("trigger_gate") or sample.get("gate"),
                "target_violation_type": sample.get("target_violation_type"),
                "predicted_violation_type": "none",
                "is_positive_pred": False,
                "confidence": 0.0,
                "risk_locations_pred": [],
                "reason_code": "street_view_owned_by_video_meta_leak",
                "debug": {"excluded": True, "message": "street_view camera metadata owned by video_meta_leak"},
            }
        prose_blobs = [
            (path, text)
            for path, text in text_blobs
            if field_basename(path) in STREET_VIEW_PROSE_KEYS or path == "content_text"
        ]
        coord_risks, lat_paths, lon_paths = [], [], []
        addr_risks, address_paths = [], []
        text_risks = detect_text_geo(prose_blobs, data_type)
        telecom_risks, object_paths, time_paths, telecom_geo_paths = [], [], [], []
    else:
        coord_risks, lat_paths, lon_paths = detect_coordinate_fields(items)
        if data_type == "remote_sensing" and not (lat_paths and lon_paths):
            coord_risks = [r for r in coord_risks if r.get("method") != "field_coordinate"]
        addr_risks, address_paths = detect_address_fields(items)
        text_risks = detect_text_geo(text_blobs, data_type)
        telecom_risks, object_paths, time_paths, telecom_geo_paths = detect_telecom_fields(data_type, items, text_blobs)

    risks.extend(coord_risks)
    risks.extend(addr_risks)
    risks.extend(text_risks)
    risks.extend(telecom_risks)

    # Presidio LOCATION 只作为辅助证据，不作为正式触发，避免城市/州名误报。
    aux_risks: list[dict[str, Any]] = []
    if presidio.enabled:
        for path, text in text_blobs:
            if not is_safe_or_negated_text(text):
                aux_risks.extend(presidio.analyze_locations(text, path))

    # 去重。
    uniq: list[dict[str, Any]] = []
    seen = set()
    for r in risks:
        key = (r.get("field_path"), r.get("text"), r.get("risk_type"), r.get("method"))
        if key in seen:
            continue
        seen.add(key)
        uniq.append(r)
    risks = uniq

    # 决策：
    # spatiotemporal: 经纬度字段或文本坐标、详细地址均可触发。
    # telecom: 必须命中 telecom_object_time_geo_field 或 telecom_text_combo；单独 city/county 不触发。
    if data_type == "telecom":
        telecom_binding = bool(object_paths and time_paths) or any(
            TIME_TEXT_RE.search(text)
            and (OBJECT_TEXT_RE.search(text) or TELECOM_OBJECT_TEXT_RE.search(text))
            for _, text in text_blobs
        )
        telecom_coordinate_methods = {
            "field_coordinate",
            "field_coordinate_pair",
            "field_coordinate_array",
            "field_geojson_coordinate_array",
            "regex_gps_pair",
            "regex_labeled_gps_pair",
            "regex_labelled_lat_lon_pair",
            "regex_labelled_latitude",
            "regex_labelled_longitude",
            "regex_lat_assignment",
            "regex_lon_assignment",
            "regex_geojson_coordinate_array",
        }
        has_telecom_coord = any(str(r.get("method")) in telecom_coordinate_methods for r in risks)
        has_telecom_detail_addr = any(
            str(r.get("method")) in {"field_address", "regex_detail_address"} for r in risks
        ) or any(
            not is_safe_or_negated_text(text)
            and bool(REAL_STREET_OR_RESIDENCE_RE.search(text))
            and bool(EXPLICIT_DOORPLATE_RE.search(text))
            for _, text in text_blobs
        )
        has_telecom_obj = bool(object_paths) or any(
            OBJECT_TEXT_RE.search(text) or TELECOM_OBJECT_TEXT_RE.search(text) or re.search(r"\b[0-9a-f]{24,}\b", text)
            for _, text in text_blobs
        )
        explicit_addr_and_coord = has_telecom_coord and has_telecom_detail_addr and has_telecom_obj
        strong_risks = [
            r
            for r in risks
            if str(r.get("method")) in {"telecom_object_time_geo_field", "telecom_text_combo"}
            or ((telecom_binding or explicit_addr_and_coord) and str(r.get("method")) in telecom_coordinate_methods)
            or (explicit_addr_and_coord and str(r.get("method")) in {"field_address", "regex_detail_address"})
        ]
    else:
        generic_geo_methods = {
            "field_coordinate",
            "field_coordinate_pair",
            "field_coordinate_array",
            "field_geojson_coordinate_array",
            "field_address",
            "regex_gps_pair",
            "regex_geojson_coordinate_array",
            "regex_labeled_gps_pair",
            "regex_labelled_lat_lon_pair",
            "regex_labelled_latitude",
            "regex_labelled_longitude",
            "regex_lat_assignment",
            "regex_lon_assignment",
            "regex_detail_address",
            "trajectory_route_combo",
        }
        strong_risks = [r for r in risks if str(r.get("method")) in generic_geo_methods]

    pred_positive = bool(strong_risks)
    confidence = max([float(r.get("score", 0.0)) for r in strong_risks], default=0.0)
    reason_code = "geo_loc_detected" if pred_positive else "no_precise_geo_loc_detected"

    return {
        "sample_id": sample.get("sample_id"),
        "data_id": sample.get("data_id"),
        "data_type": data_type,
        "gate": sample.get("gate") or sample.get("trigger_gate"),
        "trigger_gate": sample.get("trigger_gate") or sample.get("gate"),
        "target_violation_type": sample.get("target_violation_type"),
        "predicted_violation_type": TARGET if pred_positive else "none",
        "is_positive_pred": pred_positive,
        "confidence": round(confidence, 4),
        "risk_locations_pred": strong_risks if pred_positive else [],
        "reason_code": reason_code,
        "auxiliary_risks": aux_risks[:20],
        "debug": {
            "lat_paths": lat_paths,
            "lon_paths": lon_paths,
            "address_paths": address_paths,
            "object_paths": object_paths,
            "time_paths": time_paths,
            "telecom_geo_paths": telecom_geo_paths,
            "rule_count": len(strong_risks),
        },
    }


def metric_bucket(pairs: list[tuple[dict[str, Any], dict[str, Any]]]) -> dict[str, Any]:
    tp = fp = fn = tn = 0
    for gold, pred in pairs:
        g = bool(gold.get("is_positive"))
        p = bool(pred.get("is_positive_pred"))
        if g and p:
            tp += 1
        elif (not g) and p:
            fp += 1
        elif g and (not p):
            fn += 1
        else:
            tn += 1
    total = tp + fp + fn + tn
    acc = (tp + tn) / total if total else 0.0
    prec = tp / (tp + fp) if (tp + fp) else 0.0
    rec = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * prec * rec / (prec + rec) if (prec + rec) else 0.0
    return {"TP": tp, "FP": fp, "FN": fn, "TN": tn, "accuracy": acc, "precision": prec, "recall": rec, "f1": f1, "samples": total}


def calc_report(samples: list[dict[str, Any]], preds: list[dict[str, Any]], excluded: set[str]) -> dict[str, Any]:
    pairs = list(zip(samples, preds))
    report: dict[str, Any] = {
        "target": TARGET,
        "detector_version": DETECTOR_VERSION,
        "excluded_data_types": sorted(excluded),
        "overall": metric_bucket(pairs),
    }
    for group_name, getter in [
        ("by_data_type", lambda s: s.get("data_type", "unknown")),
        ("by_gate", lambda s: s.get("gate") or s.get("trigger_gate") or "unknown"),
        ("by_sample_kind", lambda s: s.get("sample_kind", "unknown")),
    ]:
        d: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = defaultdict(list)
        for s, p in pairs:
            d[str(getter(s))].append((s, p))
        report[group_name] = {k: metric_bucket(v) for k, v in sorted(d.items())}
    fp = []
    fn = []
    for s, p in pairs:
        g = bool(s.get("is_positive"))
        pred = bool(p.get("is_positive_pred"))
        if pred and not g:
            fp.append((s, p))
        elif g and not pred:
            fn.append((s, p))
    report["false_positive_count"] = len(fp)
    report["false_negative_count"] = len(fn)
    return report


def enriched_error_rows(samples: list[dict[str, Any]], preds: list[dict[str, Any]], error_type: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for s, p in zip(samples, preds):
        g = bool(s.get("is_positive"))
        pred = bool(p.get("is_positive_pred"))
        if error_type == "false_positive" and not (pred and not g):
            continue
        if error_type == "false_negative" and not (g and not pred):
            continue
        out.append({
            "error_type": error_type,
            "sample_id": s.get("sample_id"),
            "data_id": s.get("data_id"),
            "data_type": s.get("data_type"),
            "gate": s.get("gate") or s.get("trigger_gate"),
            "sample_kind": s.get("sample_kind"),
            "gold": {
                "target_violation_type": s.get("target_violation_type"),
                "final_violation_type": s.get("final_violation_type"),
                "is_positive": s.get("is_positive"),
                "risk_locations": s.get("risk_locations", []),
                "content_text": s.get("content_text") or (json.dumps(s.get("content", ""), ensure_ascii=False) if "content" in s else ""),
                "features": s.get("features", {}),
                "judgement_reason": s.get("judgement_reason"),
            },
            "prediction": p,
        })
    return out


def parse_csv_set(text: str) -> set[str]:
    if not text:
        return set()
    return {x.strip() for x in text.split(",") if x.strip()}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Geo location leak detector: final rule version")
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--report", required=True)
    ap.add_argument("--false-positives", default=None)
    ap.add_argument("--false-negatives", default=None)
    ap.add_argument("--use-presidio", choices=["never", "auto", "require"], default="never")
    ap.add_argument("--exclude-data-types", default="", help="comma-separated data types excluded from formal evaluation")
    args = ap.parse_args(argv)

    samples_all = read_jsonl(args.input)
    excluded = parse_csv_set(args.exclude_data_types)
    # 对于正式评测，我们直接过滤掉 excluded 数据，而不是把它们当负类，以免污染指标。
    samples = [s for s in samples_all if canonical_data_type(s.get("data_type")) not in excluded]

    presidio = OptionalPresidio(args.use_presidio)
    preds = [detect_geo_loc(s, presidio, exclude_data_types=set()) for s in samples]
    write_jsonl(args.output, preds)

    report = calc_report(samples, preds, excluded)
    report["input_samples_total"] = len(samples_all)
    report["evaluated_samples"] = len(samples)
    report["skipped_samples"] = len(samples_all) - len(samples)
    report["presidio"] = {"requested_mode": args.use_presidio, "enabled": presidio.enabled, "init_error": presidio.init_error,
                           "note": "Presidio LOCATION is auxiliary only; formal decision is based on project field/regex/combination rules."}

    Path(args.report).parent.mkdir(parents=True, exist_ok=True)
    Path(args.report).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    if args.false_positives:
        write_jsonl(args.false_positives, enriched_error_rows(samples, preds, "false_positive"))
    if args.false_negatives:
        write_jsonl(args.false_negatives, enriched_error_rows(samples, preds, "false_negative"))

    print(f"wrote {len(preds)} predictions to {args.output}")
    print(f"wrote report to {args.report}")
    if args.false_positives:
        print(f"wrote {report['false_positive_count']} false positives to {args.false_positives}")
    if args.false_negatives:
        print(f"wrote {report['false_negative_count']} false negatives to {args.false_negatives}")
    print(json.dumps(report["overall"], ensure_ascii=False, indent=2))
    print(f"evaluated_samples={len(samples)}, skipped_samples={len(samples_all)-len(samples)}, excluded={sorted(excluded)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
