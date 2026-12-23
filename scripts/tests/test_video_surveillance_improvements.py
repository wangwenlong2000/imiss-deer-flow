#!/usr/bin/env python3
"""Comprehensive regression tests for video_surveillance Phase 1-4 improvements.

Runs both host-level (pure stdlib + mock ES + live StreetModel if reachable)
and sandbox-level (OpenCV + FFmpeg + Ultralytics) checks.
"""
from __future__ import annotations

import http.server
import importlib.util
import json
import os
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
BUNDLE = REPO_ROOT / "skills" / "custom" / "video_surveillance"
CONFIG = str(BUNDLE / "configs" / "deerflow_config.json")


def run_skill(skill: str, args: list[str], env_extra: dict[str, str] | None = None) -> tuple[int, dict]:
    script = BUNDLE / skill / "scripts" / "run.py"
    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    proc = subprocess.run([sys.executable, str(script), *args], capture_output=True, text=True, env=env)
    out = proc.stdout.strip()
    idx = out.find("{")
    assert idx != -1, f"{skill} returned non-JSON stdout={out!r} stderr={proc.stderr!r}"
    return proc.returncode, json.loads(out[idx:])


def load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


class TestPhase1And2PurePython(unittest.TestCase):
    def test_evidence_snapshot_no_fake_file_on_missing_source(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            ev = tdp / "ev.json"
            ev.write_text(json.dumps({"event": {"event_id": "E_MISS", "image_uri": str(tdp / "nope.jpg")}}), encoding="utf-8")
            rc, res = run_skill("evidence-snapshot", ["--event-json", str(ev), "--output-dir", str(tdp / "out")])
            self.assertEqual(rc, 1)
            self.assertEqual(res["status"], "failed")
            self.assertEqual(res["error_code"], "SOURCE_NOT_FOUND")
            self.assertFalse((tdp / "out" / "evidence" / "E_MISS_snapshot.txt").exists())

    def test_evidence_snapshot_no_silent_frame0_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            f0 = tdp / "f0.jpg"
            f0.write_bytes(b"dummy")
            frames = tdp / "frames.json"
            frames.write_text(json.dumps({"frames": [{"frame_id": "F0", "image_uri": str(f0)}]}), encoding="utf-8")
            ev = tdp / "ev.json"
            ev.write_text(json.dumps({"event": {"event_id": "E_BAD_REF", "evidence_frame_ids": ["F_NONEXISTENT"]}}), encoding="utf-8")
            rc, res = run_skill("evidence-snapshot", ["--event-json", str(ev), "--frames-json", str(frames), "--output-dir", str(tdp / "out")])
            self.assertEqual(rc, 1)
            self.assertEqual(res["error_code"], "EVIDENCE_FRAME_NOT_FOUND")

    def test_video_segment_extraction_no_fake_mp4_on_missing_source(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            rc, res = run_skill("video-segment-extraction", [
                "--event-id", "E_MISS_VID",
                "--raw-segment-uri", str(tdp / "missing.mp4"),
                "--event-elapsed-seconds", "5",
                "--output-dir", str(tdp / "out"),
            ])
            self.assertEqual(rc, 1)
            self.assertEqual(res["status"], "failed")
            self.assertEqual(res["error_code"], "SOURCE_NOT_FOUND")
            self.assertFalse((tdp / "out" / "evidence" / "E_MISS_VID_clip.mp4").exists())

    def test_duplicate_event_merge_respects_time_window(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            payload = {
                "events": [
                    {"event_id": "E1", "camera_id": "CAM_1", "event_type": "illegal_occupation", "roi_id": "ROI_1",
                     "confidence": 0.7, "start_time": "2026-05-20T09:00:00+08:00", "end_time": "2026-05-20T09:00:20+08:00"},
                    {"event_id": "E2", "camera_id": "CAM_1", "event_type": "illegal_occupation", "roi_id": "ROI_1",
                     "confidence": 0.85, "start_time": "2026-05-20T09:00:40+08:00", "end_time": "2026-05-20T09:01:00+08:00"},
                    # Same camera/type/roi but 2 hours later -> MUST NOT merge!
                    {"event_id": "E3", "camera_id": "CAM_1", "event_type": "illegal_occupation", "roi_id": "ROI_1",
                     "confidence": 0.9, "start_time": "2026-05-20T11:00:00+08:00", "end_time": "2026-05-20T11:00:20+08:00"},
                ]
            }
            p = tdp / "events.json"
            p.write_text(json.dumps(payload), encoding="utf-8")
            rc, res = run_skill("duplicate-event-merge", ["--events-json", str(p), "--time-window-seconds", "60"])
            self.assertEqual(rc, 0)
            self.assertEqual(len(res["data"]["events"]), 2)
            self.assertEqual(res["data"]["duplicates"], [{"main_event_id": "E1", "merged_event_id": "E2"}])

    def test_human_review_routing_three_tiers_and_offline_camera(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # High-risk -> priority_review (queue stays manual_review for compatibility)
            ev_high = tdp / "high.json"
            ev_high.write_text(json.dumps({"event": {"event_id": "E_FIRE", "event_type": "smoke_or_fire", "confidence": 0.95}}), encoding="utf-8")
            rc, res = run_skill("human-review-routing", ["--event-json", str(ev_high), "--config", CONFIG])
            self.assertEqual(rc, 0)
            self.assertEqual(res["data"]["review_tier"], "priority_review")
            self.assertEqual(res["data"]["priority_level"], "high")
            self.assertEqual(res["data"]["queue"], "manual_review")

            # Offline camera + missing evidence -> flagged
            ev_norm = tdp / "norm.json"
            ev_norm.write_text(json.dumps({"event": {"event_id": "E_CONG", "event_type": "traffic_congestion", "confidence": 0.95}}), encoding="utf-8")
            ch_off = tdp / "off.json"
            ch_off.write_text(json.dumps({"health_status": "offline"}), encoding="utf-8")
            rc, res2 = run_skill("human-review-routing", ["--event-json", str(ev_norm), "--camera-health-json", str(ch_off), "--require-evidence", "--config", CONFIG])
            self.assertEqual(rc, 0)
            self.assertIn("camera_health_unavailable", res2["data"]["reasons"])
            self.assertIn("incomplete_evidence", res2["data"]["reasons"])
            self.assertEqual(res2["data"]["review_tier"], "priority_review")

    def test_single_video_hybrid_review_frame_selection(self):
        mod = load_module(BUNDLE / "single-video-event-analysis/scripts/run.py", "svea_mod")
        self.assertEqual(mod.resolve_review_frame_budget(None, 30.0), 8)
        self.assertEqual(mod.resolve_review_frame_budget(None, 180.0), 12)
        self.assertEqual(mod.resolve_review_frame_budget(None, 600.0), 16)
        frames = [{"frame_id": f"c_{i}", "timestamp_seconds": float(i), "pass": "coarse"} for i in range(40)]
        # Insert a localized dense motion cluster around t=20s
        for k in range(5):
            frames.append({"frame_id": f"d_{k}", "timestamp_seconds": 20.0 + k * 0.25, "pass": "dense"})
        frames.sort(key=lambda f: f["timestamp_seconds"])
        picked = mod.select_review_frames(frames, max_frames=8)
        self.assertEqual(len(picked), 8)
        self.assertTrue(any(f["pass"] == "dense" for f in picked), "Hybrid selector must include dense peak frames")
        # Chronological order preserved
        ts = [f["timestamp_seconds"] for f in picked]
        self.assertEqual(ts, sorted(ts))

    def test_video_search_knn_query_builder(self):
        mod = load_module(BUNDLE / "video-search/scripts/run.py", "vs_mod")
        body = mod.knn_vector_search_body([0.1, 0.2], "video_vector-Qwen3-VL-Embedding-2B_urban_governance", [{"term": {"camera_id": "CAM_1"}}], 5)
        self.assertIn("knn", body)
        self.assertEqual(body["knn"]["k"], 5)
        self.assertIn("video_vector-Qwen3-VL-Embedding-2B_urban_governance", body["_source"]["excludes"])
        self.assertIn("vector", body["_source"]["excludes"])


class TestPhase3TrackingAndStats(unittest.TestCase):
    def test_object_tracking_no_same_frame_collision_and_expiry_and_loop(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # Two pedestrians very close (20px apart, well within max_dist=120) in frames 0, 1, 2
            # Previously both got merged into track_0001!
            detections = {
                "detections": [
                    {"frame_id": "f0", "source_elapsed_seconds": 0.0, "objects": [
                        {"label": "person", "confidence": 0.9, "bbox": [100, 100, 140, 200]},
                        {"label": "person", "confidence": 0.9, "bbox": [125, 100, 165, 200]},
                    ]},
                    {"frame_id": "f1", "source_elapsed_seconds": 1.0, "objects": [
                        {"label": "person", "confidence": 0.9, "bbox": [105, 100, 145, 200]},
                        {"label": "person", "confidence": 0.9, "bbox": [130, 100, 170, 200]},
                    ]},
                    # Large time gap (20s later) -> should start new track, not hijack expired track
                    {"frame_id": "f2", "source_elapsed_seconds": 21.0, "objects": [
                        {"label": "person", "confidence": 0.9, "bbox": [105, 100, 145, 200]},
                    ]},
                ]
            }
            dp = tdp / "det.json"
            dp.write_text(json.dumps(detections), encoding="utf-8")
            rc, res = run_skill("object-tracking", ["--detections-json", str(dp), "--camera-id", "CAM_1", "--max-gap-seconds", "5"])
            self.assertEqual(rc, 0)
            tracks = res["data"]["tracks"]
            self.assertEqual(len(tracks), 3, f"Expected 2 simultaneous + 1 post-gap track, got {tracks}")
            for trk in tracks:
                self.assertIn("trajectory_points", trk)
                self.assertEqual(len(trk["trajectory_points"]), len(trk["trajectory"]))

            # Loop-back movement test: object goes right 150px then returns to start -> must be "moving"
            loop_det = {
                "detections": [
                    {"frame_id": "l0", "source_elapsed_seconds": 0.0, "objects": [{"label": "car", "confidence": 0.9, "bbox": [0, 0, 50, 50]}]},
                    {"frame_id": "l1", "source_elapsed_seconds": 1.0, "objects": [{"label": "car", "confidence": 0.9, "bbox": [100, 0, 150, 50]}]},
                    {"frame_id": "l2", "source_elapsed_seconds": 2.0, "objects": [{"label": "car", "confidence": 0.9, "bbox": [0, 0, 50, 50]}]},
                ]
            }
            lp = tdp / "loop.json"
            lp.write_text(json.dumps(loop_det), encoding="utf-8")
            rc, res_loop = run_skill("object-tracking", ["--detections-json", str(lp), "--stationary-distance-pixels", "30"])
            self.assertEqual(rc, 0)
            self.assertEqual(res_loop["data"]["tracks"][0]["movement_state"], "moving")

    def test_roi_transit_uses_exact_trajectory_points(self):
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # Non-uniform timestamps: stays inside ROI from t=0 to t=8, exits at t=10
            tracks = {
                "tracks": [{
                    "track_id": "track_0001",
                    "label": "car",
                    "start_elapsed_seconds": 0.0,
                    "end_elapsed_seconds": 10.0,
                    "duration_seconds": 10.0,
                    "trajectory": [[50, 50], [50, 50], [200, 200]],
                    "trajectory_points": [
                        {"t": 0.0, "x": 50, "y": 50, "bottom_center": [50, 50]},
                        {"t": 8.0, "x": 50, "y": 50, "bottom_center": [50, 50]},
                        {"t": 10.0, "x": 200, "y": 200, "bottom_center": [200, 200]},
                    ],
                }]
            }
            rois = {"rois": [{"id": "ROI_STOP", "type": "no_parking", "polygon": [[0, 0], [100, 0], [100, 100], [0, 100]]}]}
            tp, rp = tdp / "t.json", tdp / "r.json"
            tp.write_text(json.dumps(tracks), encoding="utf-8")
            rp.write_text(json.dumps(rois), encoding="utf-8")
            rc, res = run_skill("roi-transit-statistics", ["--tracks-json", str(tp), "--rois-json", str(rp), "--dwell-seconds", "5"])
            self.assertEqual(rc, 0)
            self.assertFalse(res["data"]["dwell_seconds_is_approximate"])
            trk_stat = res["data"]["rois"][0]["tracks"][0]
            self.assertEqual(trk_stat["dwell_seconds"], 10.0)
            self.assertTrue(trk_stat["dwelled"])

    def test_object_statistics_search_after_pagination_over_1000_docs(self):
        total_docs = 1250
        all_docs = [
            {
                "_id": f"doc_{i}",
                "sort": [i],
                "_source": {
                    "video_id": f"VID_{i}",
                    "camera_id": "CAM_A" if i % 2 == 0 else "CAM_B",
                    "started_at": "2026-05-20T10:00:00+08:00",
                    "object_summary": {"by_label": {"car": 2}},
                    "tracks_summary": {"total_tracks": 1, "movement_states": {"moving": 1}},
                },
            }
            for i in range(total_docs)
        ]
        seen_bodies = []

        class MockES(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                seen_bodies.append(body)
                size = int(body.get("size", 500))
                after = body.get("search_after")
                start = (int(after[0]) + 1) if after else 0
                page = all_docs[start : start + size]
                resp = {"hits": {"total": {"value": total_docs}, "hits": page}}
                raw = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        with socketserver.TCPServer(("127.0.0.1", 0), MockES) as httpd:
            port = httpd.server_address[1]
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                rc, res = run_skill(
                    "object-statistics",
                    ["--group-by", "label,camera"],
                    env_extra={"ES_URL": f"http://127.0.0.1:{port}"},
                )
            finally:
                httpd.shutdown()

        self.assertEqual(rc, 0)
        data = res["data"]
        self.assertEqual(data["matched_videos"], total_docs)
        self.assertEqual(data["total_matched_videos"], total_docs)
        self.assertFalse(data["truncated"])
        self.assertEqual(data["total_objects"], total_docs * 2)
        self.assertEqual(data["total_tracks"], total_docs)
        self.assertIn("by_label", data)
        self.assertIn("by_camera", data)
        self.assertNotIn("by_time_bucket", data)
        self.assertNotIn("movement_states", data)
        self.assertEqual(len(seen_bodies), 3)
        self.assertIn("video_vector-Qwen3-VL-Embedding-2B_urban_governance", seen_bodies[0]["_source"]["excludes"])


class TestOpenCVAndLiveStreetModel(unittest.TestCase):
    def test_camera_health_check_detects_real_defects_when_cv2_available(self):
        try:
            import cv2
            import numpy as np
        except ModuleNotFoundError:
            self.skipTest("OpenCV not installed in host Python (tested inside sandbox)")

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # 1) Black frames -> offline + black_screen
            black = np.zeros((240, 320, 3), dtype=np.uint8)
            frames_b = []
            for i in range(3):
                p = tdp / f"black_{i}.jpg"
                cv2.imwrite(str(p), black)
                frames_b.append({"frame_id": f"b{i}", "image_uri": str(p), "source_elapsed_seconds": float(i)})
            fb = tdp / "fb.json"
            fb.write_text(json.dumps({"frames": frames_b}), encoding="utf-8")
            rc, res_b = run_skill("camera-health-check", ["--frames-json", str(fb)])
            self.assertEqual(rc, 0)
            self.assertEqual(res_b["data"]["health_status"], "offline")
            self.assertTrue(any(i["type"] == "black_screen" for i in res_b["data"]["issues"]))

            # 2) Frozen sharp textured frames -> degraded + frozen
            rng = np.random.default_rng(42)
            sharp = rng.integers(30, 220, size=(240, 320, 3), dtype=np.uint8)
            frames_f = []
            for i in range(4):
                p = tdp / f"frozen_{i}.jpg"
                cv2.imwrite(str(p), sharp)
                frames_f.append({"frame_id": f"f{i}", "image_uri": str(p), "source_elapsed_seconds": float(i)})
            ff = tdp / "ff.json"
            ff.write_text(json.dumps({"frames": frames_f}), encoding="utf-8")
            rc, res_f = run_skill("camera-health-check", ["--frames-json", str(ff)])
            self.assertEqual(rc, 0)
            self.assertEqual(res_f["data"]["health_status"], "degraded")
            self.assertTrue(any(i["type"] == "frozen" for i in res_f["data"]["issues"]))

            # 3) Privacy masking: blur vs pixelate vs solid produce distinct bytes & CLI overrides config
            src_img = tdp / "src.jpg"
            cv2.imwrite(str(src_img), sharp)
            reg_json = tdp / "reg.json"
            reg_json.write_text(json.dumps({"sensitive_regions": [{"type": "face", "bbox": [40, 40, 180, 180]}]}), encoding="utf-8")
            outputs = {}
            for method in ("gaussian_blur", "pixelate", "solid"):
                out_img = tdp / f"masked_{method}.jpg"
                rc, res_m = run_skill("privacy-masking", [
                    "--image-uri", str(src_img),
                    "--sensitive-regions-json", str(reg_json),
                    "--method", method,
                    "--output-image", str(out_img),
                    "--config", CONFIG,
                ])
                self.assertEqual(rc, 0, res_m)
                self.assertEqual(res_m["data"]["method"], method)
                self.assertTrue(res_m["data"]["sha256"].startswith("sha256:"))
                outputs[method] = out_img.read_bytes()
            self.assertNotEqual(outputs["gaussian_blur"], outputs["pixelate"])
            self.assertNotEqual(outputs["gaussian_blur"], outputs["solid"])
            self.assertNotEqual(outputs["pixelate"], outputs["solid"])

    def test_live_streetmodel_image_base64_embedding(self):
        import urllib.request
        try:
            with urllib.request.urlopen("http://127.0.0.1:3130/health", timeout=2) as resp:
                if resp.status != 200:
                    self.skipTest("Local StreetModel not healthy")
        except Exception:
            self.skipTest("Local StreetModel not reachable from this environment")

        mod = load_module(BUNDLE / "video-search/scripts/run.py", "vs_live")
        # Valid 64x64 RGB PNG bytes (Qwen3-VL requires >= 28x28)
        import struct, zlib
        raw = b"".join(b"\x00" + bytes([100, 150, 200] * 64) for _ in range(64))
        def _chunk(tag: bytes, payload: bytes) -> bytes:
            return struct.pack(">I", len(payload)) + tag + payload + struct.pack(">I", zlib.crc32(tag + payload) & 0xFFFFFFFF)
        tiny_png = b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", struct.pack(">IIBBBBB", 64, 64, 8, 2, 0, 0, 0)) + _chunk(b"IDAT", zlib.compress(raw)) + _chunk(b"IEND", b"")
        embedder = mod.StreetModelEmbedder(
            base_url="http://127.0.0.1:3130",
            model="Qwen3-VL-Embedding-2B",
            dims=2048,
            batch_size=1,
            timeout_seconds=60,
            text_instruction="test",
            image_instruction="Represent this query image for retrieving semantically similar surveillance videos.",
        )
        vec = embedder.encode_image_bytes(tiny_png, media_type="image/png")
        self.assertEqual(len(vec), 2048)
        self.assertTrue(any(abs(x) > 1e-6 for x in vec))


if __name__ == "__main__":
    unittest.main(verbosity=2)
