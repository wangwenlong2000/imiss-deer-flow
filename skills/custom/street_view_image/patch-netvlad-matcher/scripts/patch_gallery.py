#!/usr/bin/env python3
"""Manage the independent local Patch-NetVLAD reference street-view gallery."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from patch_netvlad_client import PatchNetVLADClient, PatchNetVLADClientError


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service-url", default=None, help="Override PATCH_NETVLAD_BASE_URL")
    parser.add_argument("--timeout", type=int, default=180)
    sub = parser.add_subparsers(dest="action", required=True)

    sub.add_parser("health", help="Check Patch-NetVLAD service health")
    sub.add_parser("list", help="List reference images in local gallery")

    p_add = sub.add_parser("add", help="Add a street-view image to local gallery")
    p_add.add_argument("--image", required=True, help="Path to reference street-view image")
    p_add.add_argument("--place-name", required=True, help="Human-readable place name")
    p_add.add_argument("--latitude", "--lat", type=float, default=None, dest="latitude")
    p_add.add_argument("--longitude", "--lon", type=float, default=None, dest="longitude")
    p_add.add_argument("--note", default="")
    p_add.add_argument("--id", default=None, dest="ref_id")

    p_rm = sub.add_parser("remove", help="Remove a reference image by ID")
    p_rm.add_argument("--id", required=True, dest="ref_id")

    args = parser.parse_args(argv)
    client = PatchNetVLADClient(base_url=args.service_url, timeout=args.timeout)

    try:
        if args.action == "health":
            res = client.health()
        elif args.action == "list":
            res = client.list_gallery()
        elif args.action == "add":
            res = client.add_reference(
                image_path=args.image,
                place_name=args.place_name,
                latitude=args.latitude,
                longitude=args.longitude,
                note=args.note,
                ref_id=args.ref_id,
            )
        else:
            res = client.remove_reference(args.ref_id)
    except (PatchNetVLADClientError, FileNotFoundError, ValueError) as exc:
        code = getattr(exc, "code", type(exc).__name__)
        print(json.dumps({"skill": "patch-netvlad-matcher", "status": "error", "error_code": code, "error": str(exc)}, ensure_ascii=False))
        return 1

    print(json.dumps({"skill": "patch-netvlad-matcher", "status": "ok", "action": args.action, **res}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
