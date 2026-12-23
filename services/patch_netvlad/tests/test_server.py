"""Contract tests for services/patch_netvlad HTTP server, OpenCV renderer, and LRU feature cache."""
from __future__ import annotations

import base64
from http.server import ThreadingHTTPServer
import io
import json
from pathlib import Path
import sys
import threading
import unittest
import urllib.error
import urllib.request

import numpy as np
from PIL import Image

SVC_DIR = Path(__file__).resolve().parents[1]
if str(SVC_DIR) not in sys.path:
    sys.path.insert(0, str(SVC_DIR))

from engine import (
    FeatureLRUCache,
    ServiceInputError,
    decode_base64_image,
    parse_optional_float,
    render_match_png_opencv,
    sanitize_image_bytes,
)
from server import make_handler


def make_test_jpeg_b64(color=(100, 150, 200), size=(64, 48)) -> str:
    img = Image.new("RGB", size, color=color)
    buf = io.BytesIO()
    img.save(buf, format="JPEG")
    return base64.b64encode(buf.getvalue()).decode("ascii")


class FakeEngine:
    def __init__(self):
        self.items = [
            {"id": "ref_1", "filename": "ref_1.jpg", "place_name": "Tokyo Station", "lat": 35.6812, "lon": 139.7671, "note": ""}
        ]

    def health(self):
        return {
            "status": "ok",
            "service": "patch-netvlad",
            "model_loaded": True,
            "device": "cpu",
            "renderer": "opencv",
            "gallery_count": len(self.items),
        }

    def list_gallery(self):
        return list(self.items)

    def add_reference(self, raw_bytes, place_name, lat=None, lon=None, note="", ref_id=None):
        if not place_name:
            raise ServiceInputError("place_name is required")
        item = {
            "id": ref_id or f"ref_{len(self.items) + 1}",
            "filename": "added.jpg",
            "place_name": place_name,
            "lat": lat,
            "lon": lon,
            "note": note,
        }
        self.items.append(item)
        return {"item": item, "extract_sec": 0.01, "gallery_count": len(self.items)}

    def remove_reference(self, ref_id):
        for i, item in enumerate(self.items):
            if item["id"] == ref_id:
                removed = self.items.pop(i)
                return {"removed": removed, "gallery_count": len(self.items)}
        raise KeyError(f"Reference not found: {ref_id}")

    def localize(self, query_bytes, top_k=3, include_vis=True):
        return {
            "mode": "local_gallery",
            "device": "cpu",
            "reference_count": len(self.items),
            "predicted_location": {
                "id": "ref_1",
                "place_name": "Tokyo Station",
                "latitude": 35.6812,
                "longitude": 139.7671,
                "patch_netvlad_score": 0.87,
                "ransac_inliers": 24,
            },
            "ranking": [{"id": "ref_1", "fine_rank": 1, "coarse_rank": 1, "patch_netvlad_score": 0.87, "ransac_inliers": 24}],
            "visualization_base64": make_test_jpeg_b64() if include_vis else None,
        }

    def rerank(self, query_bytes, candidates, top_k=None, include_vis=True):
        if not isinstance(candidates, list) or not candidates:
            raise ServiceInputError("candidates must be a non-empty list")
        ranked = []
        for idx, c in enumerate(candidates, start=1):
            ranked.append(
                {
                    "id": c.get("id", f"cand_{idx}"),
                    "source": c.get("source", "es_street"),
                    "fine_rank": idx,
                    "es_rank": c.get("es_rank", idx),
                    "patch_netvlad_score": round(0.9 - idx * 0.1, 4),
                    "ransac_inliers": max(1, 30 - idx * 5),
                    "latitude": c.get("latitude"),
                    "longitude": c.get("longitude"),
                }
            )
        if top_k is not None:
            ranked = ranked[:top_k]
        return {
            "mode": "candidate_rerank",
            "device": "cpu",
            "candidate_count": len(candidates),
            "valid_count": len(ranked),
            "failed_candidates": [],
            "best_match": ranked[0],
            "ranking": ranked,
            "visualization_base64": make_test_jpeg_b64() if include_vis else None,
        }

    def match_pair(self, query_bytes, reference_bytes, query_label="Query", reference_label="Reference", include_vis=True):
        return {
            "mode": "pair_match",
            "device": "cpu",
            "query_label": query_label,
            "reference_label": reference_label,
            "global_l2_distance": 0.123,
            "patch_netvlad_score": 0.91,
            "ransac_inliers": 32,
            "scale_scores": [0.85, 0.92, 0.95],
            "visualization_base64": make_test_jpeg_b64() if include_vis else None,
        }


class PatchNetVLADServerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = FakeEngine()
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(cls.engine))
        cls.port = cls.server.server_address[1]
        cls.base = f"http://127.0.0.1:{cls.port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def _req(self, method: str, path: str, payload: dict | None = None):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_health_and_gallery_lifecycle(self):
        status, body = self._req("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["service"], "patch-netvlad")

        status, body = self._req("GET", "/gallery")
        self.assertEqual(status, 200)
        self.assertEqual(body["count"], 1)

        status, body = self._req(
            "POST",
            "/gallery/add",
            {
                "image_base64": make_test_jpeg_b64(),
                "place_name": "Shibuya Crossing",
                "latitude": 35.6595,
                "longitude": 139.7004,
                "id": "ref_shibuya",
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["item"]["id"], "ref_shibuya")
        self.assertEqual(body["gallery_count"], 2)

        status, body = self._req("POST", "/gallery/remove", {"id": "ref_shibuya"})
        self.assertEqual(status, 200)
        self.assertEqual(body["gallery_count"], 1)

        status, _ = self._req("POST", "/gallery/remove", {"id": "nonexistent"})
        self.assertEqual(status, 404)

    def test_localize_rerank_and_match_pair(self):
        img_b64 = make_test_jpeg_b64()

        status, body = self._req("POST", "/localize", {"image_base64": img_b64, "top_k": 3})
        self.assertEqual(status, 200)
        self.assertEqual(body["predicted_location"]["id"], "ref_1")
        self.assertTrue(body["visualization_base64"])

        status, body = self._req(
            "POST",
            "/rerank",
            {
                "query_image_base64": img_b64,
                "candidates": [
                    {"id": "es_1", "image_base64": img_b64, "latitude": 35.68, "longitude": 139.76, "es_score": 0.91},
                    {"id": "es_2", "image_base64": img_b64, "latitude": 35.69, "longitude": 139.75, "es_score": 0.88},
                ],
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["best_match"]["id"], "es_1")
        self.assertEqual(body["valid_count"], 2)

        status, body = self._req(
            "POST",
            "/match_pair",
            {
                "query_image_base64": img_b64,
                "reference_image_base64": img_b64,
                "query_label": "A",
                "reference_label": "B",
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["ransac_inliers"], 32)
        self.assertEqual(len(body["scale_scores"]), 3)

    def test_validation_errors(self):
        status, _ = self._req("POST", "/localize", {"top_k": 3})
        self.assertEqual(status, 400)

        status, _ = self._req("POST", "/rerank", {"query_image_base64": make_test_jpeg_b64(), "candidates": []})
        self.assertEqual(status, 400)

        with self.assertRaises(ServiceInputError):
            decode_base64_image("not-base64!!!")
        with self.assertRaises(ServiceInputError):
            sanitize_image_bytes(b"not an image")
        with self.assertRaises(ServiceInputError):
            parse_optional_float(120.0, -90.0, 90.0, "latitude")

    def test_lru_cache_and_opencv_renderer(self):
        cache = FeatureLRUCache(capacity=2)
        self.assertIsNone(cache.get("k1"))
        cache.put("k1", ("g1", ["l1"]))
        cache.put("k2", ("g2", ["l2"]))
        self.assertEqual(cache.get("k1"), ("g1", ["l1"]))
        cache.put("k3", ("g3", ["l3"]))  # evicts k2 (LRU)
        self.assertIsNone(cache.get("k2"))
        self.assertEqual(cache.get("k1"), ("g1", ["l1"]))
        self.assertEqual(cache.stats()["hits"], 2)
        self.assertEqual(cache.stats()["size"], 2)

        q_bgr = np.full((120, 160, 3), 80, dtype=np.uint8)
        r_bgr = np.full((120, 160, 3), 140, dtype=np.uint8)
        pts_q = [np.array([[20.0, 30.0], [80.0, 60.0]])]
        pts_r = [np.array([[25.0, 32.0], [84.0, 58.0]])]
        png_bytes = render_match_png_opencv(q_bgr, r_bgr, pts_q, pts_r, 160, 120, "地点测试 | Score=0.95 | Inliers=2")
        with Image.open(io.BytesIO(png_bytes)) as img:
            self.assertEqual(img.format, "PNG")
            self.assertEqual(img.size, (320, 164))


if __name__ == "__main__":
    unittest.main()
