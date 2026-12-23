#!/usr/bin/env python3
"""Direct two-image geometric verification via Patch-NetVLAD + RANSAC."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from patch_localize import ensure_output_dir, save_vis_png, write_json
from patch_netvlad_client import PatchNetVLADClient, PatchNetVLADClientError


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", required=True, help="First street-view image path")
    parser.add_argument("--reference", required=True, help="Second street-view image path")
    parser.add_argument("--query-label", default=None, help="Label shown on visualization")
    parser.add_argument("--reference-label", default=None, help="Label shown on visualization")
    parser.add_argument("--service-url", default=None, help="Override PATCH_NETVLAD_BASE_URL")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--output-dir", default="/mnt/user-data/outputs/patch-netvlad")
    parser.add_argument("--no-vis", action="store_true")
    args = parser.parse_args(argv)

    q_path = Path(args.query)
    r_path = Path(args.reference)
    if not q_path.is_file() or not r_path.is_file():
        print(json.dumps({"skill": "patch-netvlad-matcher", "status": "error", "error": "Both --query and --reference images must exist"}, ensure_ascii=False))
        return 1

    run_dir = ensure_output_dir(args.output_dir)
    client = PatchNetVLADClient(base_url=args.service_url, timeout=args.timeout)
    try:
        resp = client.match_pair(
            query_image=q_path,
            reference_image=r_path,
            query_label=args.query_label or q_path.name,
            reference_label=args.reference_label or r_path.name,
            include_vis=not args.no_vis,
        )
    except PatchNetVLADClientError as exc:
        print(json.dumps({"skill": "patch-netvlad-matcher", "status": "error", "error_code": exc.code, "error": str(exc)}, ensure_ascii=False))
        return 1

    vis_b64 = resp.pop("visualization_base64", None)
    vis_path = save_vis_png(vis_b64, run_dir / "pair_match.png")
    report_path = run_dir / "pair_match_result.json"
    files = ([vis_path] if vis_path else []) + [str(report_path)]

    report = {
        "skill": "patch-netvlad-matcher",
        "schema_version": 1,
        "status": "completed",
        "query_image": str(q_path.resolve()),
        "reference_image": str(r_path.resolve()),
        **resp,
        "visualization_path": vis_path,
        "report_path": str(report_path),
        "files": files,
    }
    write_json(report_path, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
