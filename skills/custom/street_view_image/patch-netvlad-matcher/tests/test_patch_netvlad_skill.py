"""Unit tests for patch-netvlad-matcher skill scripts (local, ES, both, pair, gallery)."""
from __future__ import annotations

import base64
from http.server import ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from PIL import Image

SKILL_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
SVC_DIR = Path(__file__).resolve().parents[5] / "services" / "patch_netvlad"
for p in (SKILL_SCRIPTS, SVC_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from server import make_handler
import patch_gallery
import patch_localize
import patch_match_pair


def _make_jpeg_bytes(color=(80, 120, 160)) -> bytes:
    img = Image.new("RGB", (64, 48), color=color)
    buf = io.BytesIO()
    img.save(buf, format="JPEG")
    return buf.getvalue()


def _make_png_b64() -> str:
    img = Image.new("RGB", (64, 48), color=(30, 180, 90))
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return base64.b64encode(buf.getvalue()).decode("ascii")


class _FakeServiceEngine:
    def __init__(self):
        self.items = [
            {"id": "local_1", "filename": "local_1.jpg", "place_name": "Local Shibuya", "lat": 35.6595, "lon": 139.7004, "note": ""}
        ]

    def health(self):
        return {"status": "ok", "service": "patch-netvlad", "model_loaded": True, "device": "cpu", "gallery_count": len(self.items)}

    def list_gallery(self):
        return list(self.items)

    def add_reference(self, raw_bytes, place_name, lat=None, lon=None, note="", ref_id=None):
        item = {"id": ref_id or "added_1", "filename": "added_1.jpg", "place_name": place_name, "lat": lat, "lon": lon, "note": note}
        self.items.append(item)
        return {"item": item, "extract_sec": 0.01, "gallery_count": len(self.items)}

    def remove_reference(self, ref_id):
        for i, item in enumerate(self.items):
            if item["id"] == ref_id:
                return {"removed": self.items.pop(i), "gallery_count": len(self.items)}
        raise KeyError(ref_id)

    def localize(self, query_bytes, top_k=5, include_vis=True):
        return {
            "mode": "local_gallery",
            "device": "cpu",
            "reference_count": len(self.items),
            "timing_sec": {"query_coarse_retrieval": 0.05, "patch_rerank_ransac": 0.1},
            "predicted_location": {
                "id": "local_1",
                "source": "local_gallery",
                "place_name": "Local Shibuya",
                "latitude": 35.6595,
                "longitude": 139.7004,
                "patch_netvlad_score": 0.72,
                "ransac_inliers": 18,
            },
            "ranking": [
                {
                    "id": "local_1",
                    "source": "local_gallery",
                    "place_name": "Local Shibuya",
                    "latitude": 35.6595,
                    "longitude": 139.7004,
                    "fine_rank": 1,
                    "coarse_rank": 1,
                    "patch_netvlad_score": 0.72,
                    "ransac_inliers": 18,
                }
            ],
            "visualization_base64": _make_png_b64() if include_vis else None,
        }

    def rerank(self, query_bytes, candidates, top_k=None, include_vis=True):
        ranked = [
            {
                "id": c["id"],
                "source": "es_street",
                "place_name": c.get("place_name", c["id"]),
                "source_path": c.get("source_path"),
                "latitude": c.get("latitude"),
                "longitude": c.get("longitude"),
                "es_rank": c.get("es_rank", idx),
                "es_score": c.get("es_score"),
                "fine_rank": idx,
                "patch_netvlad_score": round(0.95 - 0.1 * idx, 4),
                "ransac_inliers": 30 - idx * 3,
            }
            for idx, c in enumerate(candidates, start=1)
        ]
        return {
            "mode": "candidate_rerank",
            "device": "cpu",
            "candidate_count": len(candidates),
            "valid_count": len(ranked),
            "failed_candidates": [],
            "timing_sec": {"query_extract": 0.05, "candidates_rerank_ransac": 0.12},
            "best_match": ranked[0],
            "ranking": ranked,
            "visualization_base64": _make_png_b64() if include_vis else None,
        }

    def match_pair(self, query_bytes, reference_bytes, query_label="Query", reference_label="Reference", include_vis=True):
        return {
            "mode": "pair_match",
            "device": "cpu",
            "query_label": query_label,
            "reference_label": reference_label,
            "global_l2_distance": 0.08,
            "patch_netvlad_score": 0.89,
            "ransac_inliers": 27,
            "scale_scores": [0.85, 0.90, 0.92],
            "visualization_base64": _make_png_b64() if include_vis else None,
        }


class PatchNetVLADSkillTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = _FakeServiceEngine()
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(cls.engine))
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.out_root = self.root / "outputs"
        self.out_root.mkdir()
        self.es_img_root = self.root / "streetview_meta"
        self.es_img_root.mkdir()
        self.query_img = self.root / "query.jpg"
        self.query_img.write_bytes(_make_jpeg_bytes((120, 90, 60)))
        self.es_cand_img = self.es_img_root / "es_001.jpg"
        self.es_cand_img.write_bytes(_make_jpeg_bytes((60, 120, 90)))

    def tearDown(self):
        self.tmp.cleanup()

    def test_local_source_and_pair_and_gallery(self):
        env = {
            "STREET_OUTPUT_ROOT": str(self.out_root),
            "PATCH_NETVLAD_BASE_URL": self.base,
        }
        with patch.dict(os.environ, env):
            rc = patch_localize.main([
                "--query", str(self.query_img),
                "--source", "local",
                "--output-dir", str(self.out_root / "patch-netvlad"),
                "--no-geocode",
            ])
            self.assertEqual(rc, 0)
            reports = list((self.out_root / "patch-netvlad").rglob("localization_result.json"))
            self.assertEqual(len(reports), 1)
            data = json.loads(reports[0].read_text(encoding="utf-8"))
            self.assertEqual(data["status"], "matched")
            self.assertEqual(data["best_source"], "local_gallery")
            self.assertTrue(Path(data["visualization_path"]).is_file())

            rc_pair = patch_match_pair.main([
                "--query", str(self.query_img),
                "--reference", str(self.es_cand_img),
                "--output-dir", str(self.out_root / "pair"),
            ])
            self.assertEqual(rc_pair, 0)
            pair_reports = list((self.out_root / "pair").rglob("pair_match_result.json"))
            self.assertEqual(len(pair_reports), 1)
            pair_data = json.loads(pair_reports[0].read_text(encoding="utf-8"))
            self.assertEqual(pair_data["ransac_inliers"], 27)
            self.assertTrue(Path(pair_data["visualization_path"]).is_file())

            self.assertEqual(patch_gallery.main(["list"]), 0)
            self.assertEqual(
                patch_gallery.main([
                    "add",
                    "--image", str(self.query_img),
                    "--place-name", "Test Place",
                    "--lat", "35.68",
                    "--lon", "139.76",
                    "--id", "ref_test_add",
                ]),
                0,
            )
            self.assertEqual(patch_gallery.main(["remove", "--id", "ref_test_add"]), 0)

    def test_es_and_both_sources(self):
        fake_hits = [
            {
                "_id": "es_doc_1",
                "_score": 0.91,
                "_source": {
                    "id": "es_doc_1",
                    "source_path": "/mnt/nas/streetview_meta/es_001.jpg",
                    "address": "Tokyo ES Street",
                    "metadata": {"latitude": 35.6812, "longitude": 139.7671},
                },
            }
        ]
        env = {
            "STREET_OUTPUT_ROOT": str(self.out_root),
            "STREET_LOCAL_IMAGE_ROOT": str(self.es_img_root),
            "PATCH_NETVLAD_BASE_URL": self.base,
        }
        with patch.dict(os.environ, env), patch.object(
            patch_localize, "fetch_es_street_hits", return_value=(fake_hits, {"index": "street", "strategy": "image_knn"})
        ):
            rc = patch_localize.main([
                "--query", str(self.query_img),
                "--source", "both",
                "--output-dir", str(self.out_root / "both"),
                "--no-geocode",
            ])
            self.assertEqual(rc, 0)
            reports = list((self.out_root / "both").rglob("localization_result.json"))
            self.assertEqual(len(reports), 1)
            data = json.loads(reports[0].read_text(encoding="utf-8"))
            self.assertEqual(data["status"], "matched")
            self.assertEqual(data["best_source"], "es_street")
            self.assertIn("es_street", data["sources"])
            self.assertIn("local_gallery", data["sources"])
            self.assertTrue(Path(data["sources"]["es_street"]["best_match"]["exported_image_path"]).is_file())


if __name__ == "__main__":
    unittest.main()
