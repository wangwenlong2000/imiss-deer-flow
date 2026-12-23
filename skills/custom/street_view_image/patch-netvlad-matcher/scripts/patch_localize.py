#!/usr/bin/env python3
"""Unified Patch-NetVLAD street-view localization CLI supporting both ES street index and local reference gallery."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
from typing import Any
from uuid import uuid4

from PIL import Image

SCRIPT_DIR = Path(__file__).resolve().parent
LOCATION_MATCHER_SCRIPTS = SCRIPT_DIR.parents[1] / "location-matcher" / "scripts"
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if LOCATION_MATCHER_SCRIPTS.is_dir() and str(LOCATION_MATCHER_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(LOCATION_MATCHER_SCRIPTS))

from patch_netvlad_client import PatchNetVLADClient, PatchNetVLADClientError, encode_image_file


def outputs_root() -> Path:
    return Path(os.environ.get("STREET_OUTPUT_ROOT", "/mnt/user-data/outputs")).resolve()


def ensure_output_dir(destination: str | Path) -> Path:
    root = outputs_root()
    target = (Path(destination) / uuid4().hex[:12]).resolve()
    if not target.is_relative_to(root):
        raise ValueError(f"Output directory must stay inside {root}, got {target}")
    target.mkdir(parents=True, exist_ok=False)
    return target


def write_json(path: Path, data: dict[str, Any]) -> None:
    tmp = path.with_suffix(".part")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def save_vis_png(vis_b64: str | None, target: Path) -> str | None:
    if not vis_b64:
        return None
    raw = base64.b64decode(vis_b64)
    target.write_bytes(raw)
    return str(target)


def resolve_es_image(source_path: str) -> Path:
    """Resolve an ES street doc source_path from NAS or local read-only street dataset."""
    nas = Path("/mnt/nas/streetview_meta")
    local = Path(os.environ.get("STREET_LOCAL_IMAGE_ROOT", "/mnt/datasets/street/streetview_meta")).resolve()
    roots = [local]
    try:
        roots.append(nas.resolve())
    except OSError:
        pass
    extra_roots = os.environ.get("PATCH_NETVLAD_ES_IMAGE_ROOTS", "")
    for item in extra_roots.split(os.pathsep):
        item = item.strip()
        if item:
            try:
                roots.append(Path(item).resolve())
            except OSError:
                pass

    requested = Path(source_path)
    choices = [requested]
    if requested.is_relative_to(nas):
        choices.append(local / requested.relative_to(nas))

    for cand in choices:
        try:
            actual = cand.resolve()
            ok = any(actual.is_relative_to(root) for root in roots) and actual.is_file()
        except OSError:
            continue
        if ok:
            if actual.suffix.lower() not in {".png", ".jpg", ".jpeg", ".webp"} or actual.stat().st_size > 32 * 1024 * 1024:
                raise ValueError("Unsupported or oversized candidate image")
            with Image.open(actual) as img:
                img.verify()
            return actual
    raise ValueError(f"Candidate original unavailable in NAS or local street dataset: {source_path}")


def try_reverse_geocode(lat: Any, lon: Any, enabled: bool = True) -> dict[str, Any] | None:
    if not enabled or not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
        return None
    try:
        from geocoding_client import GeocodingError, coordinates, failure, reverse_geocode
    except ImportError:
        return None
    try:
        coordinates(float(lat), float(lon))
        return reverse_geocode(float(lat), float(lon))
    except Exception as exc:
        if "GeocodingError" in type(exc).__name__:
            return failure(exc)
        return {"status": "error", "address": None, "error_message": str(exc)}


def _build_es_client(args: argparse.Namespace):
    from elasticsearch import Elasticsearch

    hosts = args.es_url or os.getenv("ES_URL", "http://localhost:3128")
    api_key = args.es_api_key or os.getenv("ES_API_KEY")
    username = args.es_username or os.getenv("ES_USERNAME")
    password = args.es_password or os.getenv("ES_PASSWORD")
    if api_key:
        return Elasticsearch(hosts=hosts, api_key=api_key)
    if username and password:
        return Elasticsearch(hosts=hosts, basic_auth=(username, password))
    return Elasticsearch(hosts=hosts)


def _make_geo_filter(args: argparse.Namespace) -> list[dict[str, Any]]:
    has_lat = args.center_latitude is not None
    has_lon = args.center_longitude is not None
    has_dist = args.max_distance is not None
    if any([has_lat, has_lon, has_dist]) and not all([has_lat, has_lon, has_dist]):
        raise ValueError("--center-latitude, --center-longitude and --max-distance must be provided together")
    if not all([has_lat, has_lon, has_dist]):
        return []
    return [
        {
            "script": {
                "script": {
                    "lang": "painless",
                    "source": (
                        "if (doc[params.lat_field].size() == 0 || doc[params.lon_field].size() == 0) return false; "
                        "double lat = doc[params.lat_field].value; "
                        "double lon = doc[params.lon_field].value; "
                        "double dLat = Math.toRadians(lat - params.center_lat); "
                        "double dLon = Math.toRadians(lon - params.center_lon); "
                        "double a = Math.sin(dLat / 2) * Math.sin(dLat / 2) + "
                        "Math.cos(Math.toRadians(params.center_lat)) * Math.cos(Math.toRadians(lat)) * "
                        "Math.sin(dLon / 2) * Math.sin(dLon / 2); "
                        "double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a)); "
                        "return (6371000.0 * c) <= params.max_distance;"
                    ),
                    "params": {
                        "lat_field": "metadata.latitude",
                        "lon_field": "metadata.longitude",
                        "center_lat": float(args.center_latitude),
                        "center_lon": float(args.center_longitude),
                        "max_distance": float(args.max_distance),
                    },
                }
            }
        }
    ]


def fetch_es_street_hits(args: argparse.Namespace) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Retrieve coarse candidates from the Elasticsearch `street` index."""
    es = _build_es_client(args)
    index_name = args.es_index
    geo_filter = _make_geo_filter(args)
    coarse_k = max(int(args.top_k), int(args.es_coarse_k))
    query_meta: dict[str, Any] = {"index": index_name, "coarse_k": coarse_k}

    if args.es_ids:
        id_list = [x.strip() for x in args.es_ids.split(",") if x.strip()]
        query_meta["strategy"] = "explicit_ids"
        query_meta["ids"] = id_list
        resp = es.search(
            index=index_name,
            body={
                "size": len(id_list),
                "_source": {"excludes": ["vector-*"]},
                "query": {"ids": {"values": id_list}},
            },
        )
        return resp.get("hits", {}).get("hits", []), query_meta

    import street_server

    if args.model_service_url:
        street_server.configure_base_url(args.model_service_url)

    knn_field: str
    query_vector: list[float]

    if args.description and args.es_query_mode == "text":
        vec = street_server.embed_text(args.description, instruction_key=args.instruction_key)[0]
        knn_field = f"vector-Qwen3-VL-Embedding-2B_{args.instruction_key}"
        query_vector = vec
        query_meta["strategy"] = "text_knn"
        query_meta["vector_field"] = knn_field
    else:
        vec = street_server.embed_image(args.query, model_name="ImAge4VPR")[0]
        # Match existing street index convention (first 4096 dims of ImAge4VPR)
        query_vector = list(vec[:4096])
        knn_field = "vector-ImAge4VPR"
        query_meta["strategy"] = "image_knn"
        query_meta["vector_field"] = knn_field

    knn_block: dict[str, Any] = {
        "field": knn_field,
        "query_vector": query_vector,
        "k": coarse_k,
        "num_candidates": max(coarse_k * 10, 50),
    }
    if geo_filter:
        knn_block["filter"] = {"bool": {"filter": geo_filter}}

    resp = es.search(
        index=index_name,
        body={
            "size": coarse_k,
            "_source": {"excludes": ["vector-*"]},
            "knn": knn_block,
        },
    )
    return resp.get("hits", {}).get("hits", []), query_meta


def run_es_source(
    client: PatchNetVLADClient,
    args: argparse.Namespace,
    run_dir: Path,
) -> dict[str, Any]:
    hits, query_meta = fetch_es_street_hits(args)
    if not hits:
        return {
            "source": "es_street",
            "status": "no_candidates",
            "query_meta": query_meta,
            "ranking": [],
            "best_match": None,
            "exported_candidates": [],
            "visualization_path": None,
        }

    cand_dir = run_dir / "es_candidates"
    cand_dir.mkdir(parents=True, exist_ok=True)
    rerank_payload: list[dict[str, Any]] = []
    exported: list[dict[str, Any]] = []
    missing_images: list[dict[str, Any]] = []

    for rank, hit in enumerate(hits, start=1):
        src = hit.get("_source") or {}
        meta = src.get("metadata") or {}
        doc_id = str(src.get("id") or hit.get("_id") or f"es_{rank}")
        source_path = src.get("source_path") or ""
        lat = meta.get("latitude")
        lon = meta.get("longitude")
        place_name = src.get("address") or src.get("place_name") or doc_id

        record = {
            "id": doc_id,
            "es_rank": rank,
            "es_score": hit.get("_score"),
            "source_path": source_path,
            "latitude": lat,
            "longitude": lon,
            "place_name": place_name,
        }
        try:
            original = resolve_es_image(source_path)
            local_copy = cand_dir / f"es_cand_{rank}{original.suffix.lower()}"
            shutil.copyfile(original, local_copy)
            sha256 = hashlib.sha256(local_copy.read_bytes()).hexdigest()
            record["exported_image_path"] = str(local_copy)
            record["sha256"] = sha256
            exported.append(record)
            rerank_payload.append(
                {
                    "id": doc_id,
                    "source": "es_street",
                    "place_name": place_name,
                    "source_path": source_path,
                    "latitude": lat,
                    "longitude": lon,
                    "es_rank": rank,
                    "es_score": hit.get("_score"),
                    "image_base64": encode_image_file(local_copy),
                }
            )
        except Exception as exc:
            record["image_error"] = str(exc)
            missing_images.append(record)

    if not rerank_payload:
        return {
            "source": "es_street",
            "status": "images_unavailable",
            "query_meta": query_meta,
            "ranking": [],
            "best_match": None,
            "exported_candidates": [],
            "missing_images": missing_images,
            "visualization_path": None,
        }

    rerank_resp = client.rerank_candidates(
        query_image=args.query,
        candidates=rerank_payload,
        top_k=args.top_k,
        include_vis=not args.no_vis,
    )
    vis_b64 = rerank_resp.pop("visualization_base64", None)
    vis_path = save_vis_png(vis_b64, run_dir / "es_patch_match.png")

    exported_by_id = {c["id"]: c for c in exported}
    for row in rerank_resp.get("ranking", []):
        exp = exported_by_id.get(row["id"])
        if exp:
            row["exported_image_path"] = exp["exported_image_path"]
            row["sha256"] = exp["sha256"]

    best = rerank_resp.get("best_match")
    if best and best["id"] in exported_by_id:
        best["exported_image_path"] = exported_by_id[best["id"]]["exported_image_path"]
        best["sha256"] = exported_by_id[best["id"]]["sha256"]
    if best:
        addr = try_reverse_geocode(best.get("latitude"), best.get("longitude"), enabled=not args.no_geocode)
        if addr is not None:
            best["address"] = addr.get("address")
            best["address_lookup"] = addr

    return {
        "source": "es_street",
        "status": "matched",
        "query_meta": query_meta,
        "device": rerank_resp.get("device"),
        "timing_sec": rerank_resp.get("timing_sec"),
        "candidate_count": rerank_resp.get("candidate_count"),
        "valid_count": rerank_resp.get("valid_count"),
        "failed_candidates": rerank_resp.get("failed_candidates", []),
        "missing_images": missing_images,
        "best_match": best,
        "ranking": rerank_resp.get("ranking", []),
        "visualization_path": vis_path,
    }


def run_local_source(
    client: PatchNetVLADClient,
    args: argparse.Namespace,
    run_dir: Path,
) -> dict[str, Any]:
    resp = client.localize_local(args.query, top_k=args.top_k, include_vis=not args.no_vis)
    vis_b64 = resp.pop("visualization_base64", None)
    vis_path = save_vis_png(vis_b64, run_dir / "local_patch_match.png")
    best = resp.get("predicted_location")
    if best:
        addr = try_reverse_geocode(best.get("latitude"), best.get("longitude"), enabled=not args.no_geocode)
        if addr is not None:
            best["address"] = addr.get("address")
            best["address_lookup"] = addr
    return {
        "source": "local_gallery",
        "status": "matched" if best else "no_candidates",
        "device": resp.get("device"),
        "reference_count": resp.get("reference_count"),
        "timing_sec": resp.get("timing_sec"),
        "best_match": best,
        "ranking": resp.get("ranking", []),
        "visualization_path": vis_path,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", required=True, help="Query street-view image path")
    parser.add_argument(
        "--source",
        choices=["local", "es", "both"],
        default="local",
        help="Reference source: local (independent gallery), es (ES street index), or both",
    )
    parser.add_argument("--top-k", type=int, default=3, help="Number of candidates to rerank/return")
    parser.add_argument("--es-coarse-k", type=int, default=3, help="Coarse Top-K fetched from ES before rerank")
    parser.add_argument("--es-index", default="street", help="Elasticsearch street index name")
    parser.add_argument("--es-url", default=None, help="Override ES_URL")
    parser.add_argument("--es-username", default=None, help="Override ES_USERNAME")
    parser.add_argument("--es-password", default=None, help="Override ES_PASSWORD")
    parser.add_argument("--es-api-key", default=None, help="Override ES_API_KEY")
    parser.add_argument("--es-ids", default=None, help="Comma-separated ES doc IDs to rerank directly")
    parser.add_argument("--es-query-mode", choices=["image", "text"], default="image", help="ES coarse query mode")
    parser.add_argument("--description", default=None, help="Optional text description when --es-query-mode=text")
    parser.add_argument("--instruction-key", default="urban_governance", help="Text embedding instruction key")
    parser.add_argument("--model-service-url", default=None, help="Override STREETMODEL_BASE_URL for ES coarse embed")
    parser.add_argument("--center-latitude", type=float, default=None)
    parser.add_argument("--center-longitude", type=float, default=None)
    parser.add_argument("--max-distance", type=float, default=None, help="Geo filter radius in meters")
    parser.add_argument("--service-url", default=None, help="Override PATCH_NETVLAD_BASE_URL")
    parser.add_argument("--timeout", type=int, default=180, help="HTTP timeout in seconds")
    parser.add_argument(
        "--output-dir",
        default="/mnt/user-data/outputs/patch-netvlad",
        help="Artifact output directory under STREET_OUTPUT_ROOT",
    )
    parser.add_argument("--no-vis", action="store_true", help="Skip match visualization PNG")
    parser.add_argument("--no-geocode", action="store_true", help="Skip Photon reverse geocoding")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    query_path = Path(args.query)
    if not query_path.is_file():
        print(json.dumps({"skill": "patch-netvlad-matcher", "status": "error", "error_code": "QUERY_NOT_FOUND", "error": f"Query image not found: {args.query}"}, ensure_ascii=False))
        return 1

    run_dir = ensure_output_dir(args.output_dir)
    client = PatchNetVLADClient(base_url=args.service_url, timeout=args.timeout)

    results_by_source: dict[str, Any] = {}
    errors: dict[str, dict[str, str]] = {}

    sources = ["es", "local"] if args.source == "both" else [args.source]
    for src in sources:
        try:
            if src == "es":
                results_by_source["es_street"] = run_es_source(client, args, run_dir)
            else:
                results_by_source["local_gallery"] = run_local_source(client, args, run_dir)
        except PatchNetVLADClientError as exc:
            errors[src] = {"code": exc.code, "message": str(exc)}
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            errors[src] = {"code": str(code), "message": str(exc)}

    candidates_best: list[tuple[str, dict[str, Any], str | None]] = []
    for key, payload in results_by_source.items():
        best = payload.get("best_match")
        if isinstance(best, dict):
            candidates_best.append((key, best, payload.get("visualization_path")))

    candidates_best.sort(
        key=lambda item: (float(item[1].get("patch_netvlad_score", -1e9)), int(item[1].get("ransac_inliers", 0))),
        reverse=True,
    )

    overall_best = candidates_best[0][1] if candidates_best else None
    overall_source = candidates_best[0][0] if candidates_best else None
    primary_vis = candidates_best[0][2] if candidates_best else None

    files: list[str] = []
    for payload in results_by_source.values():
        if payload.get("visualization_path"):
            files.append(payload["visualization_path"])
        best = payload.get("best_match")
        if isinstance(best, dict) and best.get("exported_image_path"):
            files.append(best["exported_image_path"])

    report_path = run_dir / "localization_result.json"
    files.append(str(report_path))

    status = "matched" if overall_best is not None else ("error" if errors and not results_by_source else "no_candidates")
    report = {
        "skill": "patch-netvlad-matcher",
        "schema_version": 1,
        "status": status,
        "requested_source": args.source,
        "query_image": str(query_path.resolve()),
        "best_source": overall_source,
        "predicted_location": overall_best,
        "visualization_path": primary_vis,
        "sources": results_by_source,
        "errors": errors,
        "report_path": str(report_path),
        "files": files,
    }
    write_json(report_path, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if status != "error" else 1


if __name__ == "__main__":
    raise SystemExit(main())
