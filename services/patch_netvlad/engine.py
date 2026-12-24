"""Thread-safe Patch-NetVLAD localization, candidate reranking, and pair verification engine."""
from __future__ import annotations

import base64
from collections import OrderedDict
import configparser
import hashlib
import io
import json
import os
import re
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from PIL import Image, ImageOps

MAX_IMAGE_BYTES = int(os.environ.get("PATCH_NETVLAD_MAX_IMAGE_BYTES", str(20 * 1024 * 1024)))
MAX_GALLERY_ITEMS = int(os.environ.get("PATCH_NETVLAD_MAX_GALLERY_ITEMS", "2000"))
MAX_RERANK_CANDIDATES = int(os.environ.get("PATCH_NETVLAD_MAX_RERANK_CANDIDATES", "50"))
FEATURE_CACHE_CAPACITY = int(os.environ.get("PATCH_NETVLAD_FEATURE_CACHE_SIZE", "256"))
ALLOWED_IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp"}


class ServiceInputError(ValueError):
    """Raised when caller supplies invalid input parameters or images."""


@dataclass
class ReferenceItem:
    id: str
    filename: str
    path: str
    place_name: str
    lat: float | None = None
    lon: float | None = None
    note: str = ""

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "filename": self.filename,
            "place_name": self.place_name,
            "lat": self.lat,
            "lon": self.lon,
            "note": self.note,
        }


class FeatureLRUCache:
    """Thread-safe bounded LRU cache keyed by image SHA-256 digest."""

    def __init__(self, capacity: int = FEATURE_CACHE_CAPACITY) -> None:
        self.capacity = max(0, int(capacity))
        self._store: OrderedDict[str, tuple[Any, list[Any]]] = OrderedDict()
        self.hits = 0
        self.misses = 0

    def get(self, key: str) -> tuple[Any, list[Any]] | None:
        if self.capacity <= 0:
            self.misses += 1
            return None
        val = self._store.get(key)
        if val is None:
            self.misses += 1
            return None
        self._store.move_to_end(key)
        self.hits += 1
        return val

    def put(self, key: str, value: tuple[Any, list[Any]]) -> None:
        if self.capacity <= 0:
            return
        if key in self._store:
            self._store.move_to_end(key)
        self._store[key] = value
        while len(self._store) > self.capacity:
            self._store.popitem(last=False)

    def stats(self) -> dict[str, int]:
        return {
            "size": len(self._store),
            "capacity": self.capacity,
            "hits": self.hits,
            "misses": self.misses,
        }


def decode_base64_image(data_b64: str) -> bytes:
    """Decode raw base64 or data URL image payload."""
    if not isinstance(data_b64, str) or not data_b64.strip():
        raise ServiceInputError("image_base64 must be a non-empty base64 string")
    raw = data_b64.strip()
    if "," in raw and raw.startswith("data:"):
        raw = raw.split(",", 1)[1]
    if len(raw) > int(MAX_IMAGE_BYTES * 1.45):
        raise ServiceInputError(f"Encoded image payload exceeds limit ({MAX_IMAGE_BYTES // (1024 * 1024)} MB)")
    try:
        decoded = base64.b64decode(raw, validate=True)
    except Exception as exc:
        raise ServiceInputError(f"Invalid base64 image payload: {exc}") from exc
    if not decoded:
        raise ServiceInputError("Decoded image payload is empty")
    if len(decoded) > MAX_IMAGE_BYTES:
        raise ServiceInputError(f"Image exceeds size limit ({MAX_IMAGE_BYTES // (1024 * 1024)} MB)")
    return decoded


def sanitize_image_bytes(raw_bytes: bytes) -> tuple[bytes, str, tuple[int, int]]:
    """Validate and normalize uploaded image bytes into clean RGB JPEG."""
    if not raw_bytes:
        raise ServiceInputError("Empty image payload")
    if len(raw_bytes) > MAX_IMAGE_BYTES:
        raise ServiceInputError(f"Image exceeds size limit ({MAX_IMAGE_BYTES // (1024 * 1024)} MB)")
    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            img.verify()
        with Image.open(io.BytesIO(raw_bytes)) as img:
            img = ImageOps.exif_transpose(img)
            if img.mode != "RGB":
                img = img.convert("RGB")
            w, h = img.size
            if w < 16 or h < 16:
                raise ServiceInputError(f"Image dimensions too small: {w}x{h}")
            if max(w, h) > 4096:
                img.thumbnail((4096, 4096), Image.Resampling.LANCZOS)
                w, h = img.size
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=92)
            return buf.getvalue(), ".jpg", (w, h)
    except ServiceInputError:
        raise
    except Exception as exc:
        raise ServiceInputError(f"Unsupported or corrupted image: {exc}") from exc


def parse_optional_float(val: Any, min_val: float, max_val: float, field_name: str) -> float | None:
    if val is None or val == "":
        return None
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ServiceInputError(f"{field_name} must be numeric") from exc
    if not (min_val <= num <= max_val):
        raise ServiceInputError(f"{field_name} must be between {min_val} and {max_val}")
    return num


def _to_ascii_label(text: str, fallback: str = "N/A", max_len: int = 48) -> str:
    """Return clean ASCII label safe for OpenCV bitmap text rendering."""
    cleaned = "".join(ch if 32 <= ord(ch) <= 126 else " " for ch in str(text or ""))
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if not cleaned:
        return fallback
    return cleaned[:max_len]


def render_match_png_opencv(
    q_bgr,
    r_bgr,
    inlier_q,
    inlier_r,
    resize_w: int,
    resize_h: int,
    header_text: str,
    left_label: str = "Query Street-View",
    right_label: str = "Best Matched Reference",
) -> bytes:
    """Render side-by-side Patch-NetVLAD RANSAC match visualization using pure OpenCV."""
    import cv2
    import numpy as np

    q_vis = cv2.resize(q_bgr, (resize_w, resize_h), interpolation=cv2.INTER_AREA)
    r_vis = cv2.resize(r_bgr, (resize_w, resize_h), interpolation=cv2.INTER_AREA)

    header_h = 44
    total_w = resize_w * 2
    canvas = np.zeros((header_h + resize_h, total_w, 3), dtype=np.uint8)
    canvas[:header_h, :] = (24, 28, 36)
    canvas[header_h:, :resize_w] = q_vis
    canvas[header_h:, resize_w:] = r_vis
    cv2.line(canvas, (resize_w, header_h), (resize_w, header_h + resize_h), (80, 90, 105), 2)

    safe_header = _to_ascii_label(header_text, fallback="Patch-NetVLAD Match", max_len=130)
    cv2.putText(
        canvas,
        safe_header,
        (14, 29),
        cv2.FONT_HERSHEY_SIMPLEX,
        0.58,
        (240, 245, 250),
        1,
        cv2.LINE_AA,
    )

    if inlier_q:
        best_scale_idx = int(np.argmax([kp.shape[0] if kp is not None else 0 for kp in inlier_q]))
        pts_q = inlier_q[best_scale_idx]
        pts_r = inlier_r[best_scale_idx]
        if pts_q is not None and len(pts_q) > 0:
            max_draw = min(len(pts_q), 60)
            step = max(1, len(pts_q) // max_draw)
            for pq, pr in zip(pts_q[::step], pts_r[::step]):
                x1, y1 = int(round(float(pq[0]))), int(round(float(pq[1]))) + header_h
                x2, y2 = int(round(float(pr[0]))) + resize_w, int(round(float(pr[1]))) + header_h
                cv2.line(canvas, (x1, y1), (x2, y2), (94, 197, 34), 1, cv2.LINE_AA)
                cv2.circle(canvas, (x1, y1), 3, (21, 204, 250), -1, cv2.LINE_AA)
                cv2.circle(canvas, (x2, y2), 3, (21, 204, 250), -1, cv2.LINE_AA)

    for origin_x, label in ((12, left_label), (resize_w + 12, right_label)):
        safe_lbl = _to_ascii_label(label, fallback="Image", max_len=36)
        (tw, th), _ = cv2.getTextSize(safe_lbl, cv2.FONT_HERSHEY_SIMPLEX, 0.52, 1)
        y0 = header_h + 10
        cv2.rectangle(canvas, (origin_x - 4, y0), (origin_x + tw + 8, y0 + th + 10), (15, 18, 24), -1)
        cv2.putText(
            canvas,
            safe_lbl,
            (origin_x + 2, y0 + th + 4),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.52,
            (255, 255, 255),
            1,
            cv2.LINE_AA,
        )

    ok, encoded = cv2.imencode(".png", canvas, [cv2.IMWRITE_PNG_COMPRESSION, 3])
    if not ok:
        raise RuntimeError("Failed to encode match visualization PNG via OpenCV")
    return encoded.tobytes()


def _resolve_code_dir(repo_root: Path) -> Path:
    candidates = []
    env_code = os.environ.get("PATCH_NETVLAD_CODE_DIR") or os.environ.get("PATCH_NETVLAD_DEMO_DIR")
    if env_code:
        candidates.append(Path(env_code))
    candidates.extend([
        repo_root / ".runtime" / "patch_netvlad" / "patchnetvlad_repo",
        repo_root / "services" / "patch_netvlad" / "vendor",
        repo_root.parent / "patch-netvlad-demo",
    ])
    for path in candidates:
        resolved = path.resolve()
        if (resolved / "patchnetvlad").is_dir():
            return resolved
    raise FileNotFoundError(
        "Patch-NetVLAD codebase not found. Run services/patch_netvlad/setup.sh or set PATCH_NETVLAD_CODE_DIR."
    )


def _apply_patch_weights(input_scores: list[float], patch_weights) -> float:
    if len(patch_weights) != len(input_scores):
        raise ValueError("patch_weights length must match number of patch scales")
    return float(sum(float(w) * float(s) for w, s in zip(patch_weights, input_scores)))


def _allowed_data_roots(repo_root: Path, gallery_dir: Path) -> list[Path]:
    raw_roots = os.environ.get("PATCH_NETVLAD_DATA_ROOTS", "")
    roots = [gallery_dir.resolve(), (repo_root / "datasets").resolve()]
    nas = Path("/mnt/nas/streetview_meta")
    try:
        if nas.exists():
            roots.append(nas.resolve())
    except OSError:
        pass
    for item in raw_roots.split(os.pathsep):
        item = item.strip()
        if item:
            try:
                roots.append(Path(item).resolve())
            except OSError:
                pass
    return roots


class PatchNetVLADEngine:
    """Lazy-loading, thread-safe Patch-NetVLAD inference engine with OpenCV rendering and LRU feature cache."""

    def __init__(
        self,
        repo_root: Path | None = None,
        code_dir: Path | None = None,
        config_path: Path | None = None,
        gallery_dir: Path | None = None,
        use_cuda: bool = False,
        feature_cache_size: int = FEATURE_CACHE_CAPACITY,
    ) -> None:
        self.repo_root = (repo_root or Path(__file__).resolve().parents[2]).resolve()
        self.code_dir = code_dir.resolve() if code_dir else _resolve_code_dir(self.repo_root)
        self.config_path = (
            config_path.resolve()
            if config_path
            else Path(
                os.environ.get(
                    "PATCH_NETVLAD_CONFIG",
                    str(self.code_dir / "patchnetvlad" / "configs" / "demo_cpu.ini"),
                )
            ).resolve()
        )
        self.gallery_dir = (
            gallery_dir.resolve()
            if gallery_dir
            else Path(
                os.environ.get(
                    "PATCH_NETVLAD_GALLERY_DIR",
                    str(self.repo_root / ".runtime" / "patch_netvlad" / "reference_db"),
                )
            ).resolve()
        )
        self.use_cuda = use_cuda or os.environ.get("PATCH_NETVLAD_USE_CUDA", "0") == "1"
        self.allowed_roots = _allowed_data_roots(self.repo_root, self.gallery_dir)

        self._lock = threading.RLock()
        self._loaded = False
        self._model = None
        self._device = None
        self._config: configparser.ConfigParser | None = None
        self._matcher = None
        self._patch_weights = None
        self._model_load_sec: float | None = None
        self._gallery_load_sec: float | None = None
        self._feature_cache = FeatureLRUCache(capacity=feature_cache_size)

        self.refs: list[ReferenceItem] = []
        self.db_global_feats: list[Any] = []
        self.db_local_list: list[list[Any]] = []
        self.db_images_bgr: list[Any] = []
        self.faiss_index = None

    def _ensure_code_on_path(self) -> None:
        code_str = str(self.code_dir)
        if code_str not in sys.path:
            sys.path.insert(0, code_str)

    def _read_metadata_only(self) -> list[ReferenceItem]:
        meta_path = self.gallery_dir / "metadata.json"
        if not meta_path.is_file():
            return []
        try:
            raw = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []
        items: list[ReferenceItem] = []
        for entry in raw:
            fname = str(entry.get("filename", ""))
            fpath = self.gallery_dir / fname
            if fname and fpath.is_file():
                items.append(
                    ReferenceItem(
                        id=str(entry.get("id", fpath.stem)),
                        filename=fname,
                        path=str(fpath),
                        place_name=str(entry.get("place_name", fpath.stem)),
                        lat=entry.get("lat"),
                        lon=entry.get("lon"),
                        note=str(entry.get("note", "")),
                    )
                )
        return items

    def health(self) -> dict[str, Any]:
        with self._lock:
            gallery_count = len(self.refs) if self._loaded else len(self._read_metadata_only())
            return {
                "status": "ok",
                "service": "patch-netvlad",
                "model_loaded": self._loaded,
                "device": str(self._device) if self._device is not None else ("cuda" if self.use_cuda else "cpu"),
                "config_path": str(self.config_path),
                "gallery_dir": str(self.gallery_dir),
                "gallery_count": gallery_count,
                "renderer": "opencv",
                "feature_cache": self._feature_cache.stats(),
                "capabilities": ["local_gallery_localize", "candidate_rerank", "pair_match", "gallery_manage"],
                "model_load_sec": self._model_load_sec,
                "gallery_load_sec": self._gallery_load_sec,
            }

    def ensure_loaded(self) -> None:
        with self._lock:
            if self._loaded:
                return
            self._ensure_code_on_path()
            import numpy as np
            import torch
            from patchnetvlad.models.local_matcher import calc_keypoint_centers_from_patches
            from patchnetvlad.models.models_generic import get_backend, get_model
            from patchnetvlad.tools import PATCHNETVLAD_ROOT_DIR
            from patchnetvlad.tools.device import get_device
            from patchnetvlad.tools.patch_matcher import PatchMatcher

            t0 = time.perf_counter()
            config = configparser.ConfigParser()
            if not self.config_path.is_file():
                raise FileNotFoundError(f"Patch-NetVLAD config not found: {self.config_path}")
            config.read(str(self.config_path))

            nocuda = not (self.use_cuda and torch.cuda.is_available())
            device = get_device(nocuda)
            encoder_dim, encoder = get_backend(pretrained=False)

            resume_ckpt = config["global_params"]["resumePath"] + config["global_params"]["num_pcs"] + ".pth.tar"
            if not os.path.isfile(resume_ckpt):
                resume_ckpt = os.path.join(PATCHNETVLAD_ROOT_DIR, resume_ckpt)
            if not os.path.isfile(resume_ckpt):
                raise FileNotFoundError(f"Pretrained checkpoint not found: {resume_ckpt}")

            checkpoint = torch.load(resume_ckpt, map_location=lambda storage, loc: storage, weights_only=False)
            assert checkpoint["state_dict"]["WPCA.0.bias"].shape[0] == int(config["global_params"]["num_pcs"])
            config["global_params"]["num_clusters"] = str(checkpoint["state_dict"]["pool.centroids"].shape[0])

            model = get_model(encoder, encoder_dim, config["global_params"], append_pca_layer=True)
            model.load_state_dict(checkpoint["state_dict"])
            model = model.to(device)
            model.eval()

            patch_sizes = [int(s) for s in config["global_params"]["patch_sizes"].split(",")]
            strides = [int(s) for s in config["global_params"]["strides"].split(",")]
            patch_weights = np.array(config["feature_match"]["patchWeights2Use"].split(","), dtype=float)
            all_keypoints = []
            all_indices = []
            for psize, stride in zip(patch_sizes, strides):
                keypoints, indices = calc_keypoint_centers_from_patches(
                    config["feature_match"], psize, psize, stride, stride
                )
                all_keypoints.append(keypoints)
                all_indices.append(indices)

            matcher = PatchMatcher(
                config["feature_match"]["matcher"],
                patch_sizes,
                strides,
                all_keypoints,
                all_indices,
            )

            self._model = model
            self._device = device
            self._config = config
            self._matcher = matcher
            self._patch_weights = patch_weights
            self._model_load_sec = round(time.perf_counter() - t0, 3)

            t_g = time.perf_counter()
            self._load_full_gallery_locked()
            self._gallery_load_sec = round(time.perf_counter() - t_g, 3)
            self._loaded = True

    def _extract_from_bgr(self, im_bgr):
        import cv2
        import numpy as np
        import torch
        from patchnetvlad.models.models_generic import get_pca_encoding
        from patchnetvlad.tools.datasets import input_transform

        assert self._config is not None and self._model is not None and self._device is not None
        pool_size = int(self._config["global_params"]["num_pcs"])
        resize_h = int(self._config["feature_extract"]["imageresizeH"])
        resize_w = int(self._config["feature_extract"]["imageresizeW"])

        im_rgb = cv2.cvtColor(im_bgr, cv2.COLOR_BGR2RGB)
        transform = input_transform((resize_h, resize_w))
        tensor = transform(Image.fromarray(im_rgb)).unsqueeze(0).to(self._device)

        with torch.no_grad():
            encoding = self._model.encoder(tensor)
            vlad_local, vlad_global = self._model.pool(encoding)
            global_feat = get_pca_encoding(self._model, vlad_global).squeeze(0).detach().cpu().numpy().astype(np.float32)

            local_feats: list[Any] = []
            for this_local in vlad_local:
                this_local_pca = (
                    get_pca_encoding(self._model, this_local.permute(2, 0, 1).reshape(-1, this_local.size(1)))
                    .reshape(this_local.size(2), this_local.size(0), pool_size)
                    .permute(1, 2, 0)
                )
                local_feats.append(this_local_pca[0].detach().cpu())

        return global_feat, local_feats

    def _decode_bytes_to_bgr(self, raw_bytes: bytes):
        import cv2
        import numpy as np

        clean_bytes, _, _ = sanitize_image_bytes(raw_bytes)
        arr = np.frombuffer(clean_bytes, dtype=np.uint8)
        im_bgr = cv2.imdecode(arr, cv2.IMREAD_COLOR)
        if im_bgr is None:
            raise ServiceInputError("Failed to decode image into OpenCV BGR array")
        return im_bgr

    def _extract_bytes_cached_locked(self, raw_bytes: bytes, need_bgr: bool = True):
        """Extract features using SHA-256 LRU cache keyed by raw image bytes."""
        digest = hashlib.sha256(raw_bytes).hexdigest()
        cached = self._feature_cache.get(digest)
        if cached is not None:
            bgr = self._decode_bytes_to_bgr(raw_bytes) if need_bgr else None
            return bgr, cached[0], cached[1], True
        bgr = self._decode_bytes_to_bgr(raw_bytes)
        g_feat, l_feats = self._extract_from_bgr(bgr)
        self._feature_cache.put(digest, (g_feat, l_feats))
        return bgr, g_feat, l_feats, False

    def _read_path_bytes(self, raw_path: str) -> bytes:
        path = Path(raw_path).resolve()
        if not any(path.is_relative_to(root) for root in self.allowed_roots):
            raise ServiceInputError(f"Image path is outside allowed data roots: {raw_path}")
        if not path.is_file() or path.suffix.lower() not in ALLOWED_IMAGE_EXTS:
            raise ServiceInputError(f"Image file not found or unsupported format: {raw_path}")
        return path.read_bytes()

    def _render_match_png_bytes(self, q_bgr, r_bgr, inlier_q, inlier_r, title: str) -> bytes:
        assert self._config is not None
        resize_h = int(self._config["feature_extract"]["imageresizeH"])
        resize_w = int(self._config["feature_extract"]["imageresizeW"])
        return render_match_png_opencv(q_bgr, r_bgr, inlier_q, inlier_r, resize_w, resize_h, title)

    def _rebuild_faiss_locked(self) -> None:
        import faiss
        import numpy as np

        if not self.db_global_feats:
            self.faiss_index = None
            return
        db_matrix = np.stack(self.db_global_feats, axis=0)
        index = faiss.IndexFlatL2(db_matrix.shape[1])
        index.add(db_matrix)
        self.faiss_index = index

    def _save_metadata_locked(self) -> None:
        self.gallery_dir.mkdir(parents=True, exist_ok=True)
        payload = [
            {
                "id": r.id,
                "filename": r.filename,
                "place_name": r.place_name,
                "lat": r.lat,
                "lon": r.lon,
                "note": r.note,
            }
            for r in self.refs
        ]
        meta_path = self.gallery_dir / "metadata.json"
        tmp = meta_path.with_suffix(".part")
        tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        tmp.replace(meta_path)

    def _load_full_gallery_locked(self) -> None:
        self.gallery_dir.mkdir(parents=True, exist_ok=True)
        self.refs = []
        self.db_global_feats = []
        self.db_local_list = []
        self.db_images_bgr = []

        for item in self._read_metadata_only():
            try:
                bgr = self._decode_bytes_to_bgr(Path(item.path).read_bytes())
                g_feat, l_feats = self._extract_from_bgr(bgr)
            except Exception:
                continue
            self.refs.append(item)
            self.db_global_feats.append(g_feat)
            self.db_local_list.append(l_feats)
            self.db_images_bgr.append(bgr)

        self._rebuild_faiss_locked()

    def list_gallery(self) -> list[dict[str, Any]]:
        with self._lock:
            items = self.refs if self._loaded else self._read_metadata_only()
            return [r.to_public_dict() for r in items]

    def add_reference(
        self,
        raw_bytes: bytes,
        place_name: str,
        lat: float | None = None,
        lon: float | None = None,
        note: str = "",
        ref_id: str | None = None,
    ) -> dict[str, Any]:
        self.ensure_loaded()
        clean_name = (place_name or "").strip()[:120]
        if not clean_name:
            raise ServiceInputError("place_name is required")
        clean_note = (note or "").strip()[:300]
        clean_bytes, ext, _ = sanitize_image_bytes(raw_bytes)
        bgr = self._decode_bytes_to_bgr(clean_bytes)

        with self._lock:
            if len(self.refs) >= MAX_GALLERY_ITEMS:
                raise ServiceInputError(f"Reference gallery capacity reached ({MAX_GALLERY_ITEMS})")

            if ref_id:
                safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", ref_id.strip())[:64]
                if not safe_id:
                    raise ServiceInputError("Invalid ref_id")
                if any(r.id == safe_id for r in self.refs):
                    raise ServiceInputError(f"Reference id already exists: {safe_id}")
            else:
                safe_id = f"ref_{uuid.uuid4().hex[:10]}"

            filename = f"{safe_id}{ext}"
            save_path = self.gallery_dir / filename
            self.gallery_dir.mkdir(parents=True, exist_ok=True)
            save_path.write_bytes(clean_bytes)

            t0 = time.perf_counter()
            g_feat, l_feats = self._extract_from_bgr(bgr)
            extract_sec = round(time.perf_counter() - t0, 3)

            item = ReferenceItem(
                id=safe_id,
                filename=filename,
                path=str(save_path),
                place_name=clean_name,
                lat=lat,
                lon=lon,
                note=clean_note,
            )
            self.refs.append(item)
            self.db_global_feats.append(g_feat)
            self.db_local_list.append(l_feats)
            self.db_images_bgr.append(bgr)
            self._rebuild_faiss_locked()
            self._save_metadata_locked()

            return {
                "item": item.to_public_dict(),
                "extract_sec": extract_sec,
                "gallery_count": len(self.refs),
            }

    def remove_reference(self, ref_id: str) -> dict[str, Any]:
        self.ensure_loaded()
        target = (ref_id or "").strip()
        if not target:
            raise ServiceInputError("id is required")
        with self._lock:
            idx = next((i for i, r in enumerate(self.refs) if r.id == target), None)
            if idx is None:
                raise KeyError(f"Reference not found: {target}")
            removed = self.refs.pop(idx)
            self.db_global_feats.pop(idx)
            self.db_local_list.pop(idx)
            self.db_images_bgr.pop(idx)
            self._rebuild_faiss_locked()
            self._save_metadata_locked()
            try:
                Path(removed.path).unlink(missing_ok=True)
            except OSError:
                pass
            return {
                "removed": removed.to_public_dict(),
                "gallery_count": len(self.refs),
            }

    def localize(self, query_bytes: bytes, top_k: int = 3, include_vis: bool = True) -> dict[str, Any]:
        import numpy as np
        import torch

        self.ensure_loaded()

        with self._lock:
            if not self.refs or self.faiss_index is None:
                raise ServiceInputError("Local reference gallery is empty; add reference images first.")

            k = max(1, min(int(top_k), len(self.refs), 20))
            t_coarse0 = time.perf_counter()
            q_bgr, q_global, q_local, q_hit = self._extract_bytes_cached_locked(query_bytes, need_bgr=include_vis)
            distances, indices = self.faiss_index.search(np.expand_dims(q_global, axis=0), k)
            t_coarse = time.perf_counter() - t_coarse0

            t_fine0 = time.perf_counter()
            q_local_t = [torch.transpose(feat, 0, 1) for feat in q_local]
            candidates: list[dict[str, Any]] = []
            best_inliers = None
            best_ref_idx: int | None = None
            best_score = -1e18

            for coarse_rank, (ref_idx, l2_dist) in enumerate(zip(indices[0].tolist(), distances[0].tolist()), start=1):
                scores, inlier_q, inlier_r = self._matcher.match(q_local_t, self.db_local_list[ref_idx])
                patch_score = -_apply_patch_weights(scores, self._patch_weights)
                inlier_count = int(sum(kp.shape[0] for kp in inlier_q if kp is not None))
                ref = self.refs[ref_idx]
                candidates.append(
                    {
                        "id": ref.id,
                        "source": "local_gallery",
                        "place_name": ref.place_name,
                        "filename": ref.filename,
                        "latitude": ref.lat,
                        "longitude": ref.lon,
                        "note": ref.note,
                        "coarse_rank": coarse_rank,
                        "global_l2_distance": round(float(l2_dist), 5),
                        "patch_netvlad_score": round(float(patch_score), 5),
                        "ransac_inliers": inlier_count,
                    }
                )
                if patch_score > best_score:
                    best_score = patch_score
                    best_ref_idx = ref_idx
                    best_inliers = (inlier_q, inlier_r)

            candidates.sort(key=lambda c: (c["patch_netvlad_score"], c["ransac_inliers"]), reverse=True)
            for fine_rank, item in enumerate(candidates, start=1):
                item["fine_rank"] = fine_rank
            t_fine = time.perf_counter() - t_fine0

            top1 = candidates[0]
            vis_b64: str | None = None
            t_vis = 0.0
            if include_vis and q_bgr is not None and best_ref_idx is not None and best_inliers is not None:
                t_v0 = time.perf_counter()
                gps_str = (
                    f"({top1['latitude']:.5f}, {top1['longitude']:.5f})"
                    if top1["latitude"] is not None and top1["longitude"] is not None
                    else "N/A"
                )
                title = (
                    f"Patch-NetVLAD Local | ID={top1['id']} | "
                    f"Score={top1['patch_netvlad_score']:.4f} | Inliers={top1['ransac_inliers']} | GPS={gps_str}"
                )
                png_bytes = self._render_match_png_bytes(
                    q_bgr, self.db_images_bgr[best_ref_idx], best_inliers[0], best_inliers[1], title
                )
                vis_b64 = base64.b64encode(png_bytes).decode("ascii")
                t_vis = time.perf_counter() - t_v0

            return {
                "mode": "local_gallery",
                "device": str(self._device),
                "reference_count": len(self.refs),
                "cache_hits": 1 if q_hit else 0,
                "timing_sec": {
                    "query_coarse_retrieval": round(t_coarse, 3),
                    "patch_rerank_ransac": round(t_fine, 3),
                    "visualization_render": round(t_vis, 3),
                },
                "predicted_location": {
                    "id": top1["id"],
                    "source": "local_gallery",
                    "place_name": top1["place_name"],
                    "latitude": top1["latitude"],
                    "longitude": top1["longitude"],
                    "note": top1["note"],
                    "patch_netvlad_score": top1["patch_netvlad_score"],
                    "ransac_inliers": top1["ransac_inliers"],
                },
                "ranking": candidates,
                "visualization_base64": vis_b64,
            }

    def rerank(
        self,
        query_bytes: bytes,
        candidates_input: list[dict[str, Any]],
        top_k: int | None = None,
        include_vis: bool = True,
    ) -> dict[str, Any]:
        """Rerank an external candidate set (e.g. ES street coarse retrieval hits) via Patch-NetVLAD + RANSAC."""
        import numpy as np
        import torch

        self.ensure_loaded()
        if not isinstance(candidates_input, list) or not candidates_input:
            raise ServiceInputError("candidates must be a non-empty list")
        if len(candidates_input) > MAX_RERANK_CANDIDATES:
            raise ServiceInputError(f"Too many candidates ({len(candidates_input)} > {MAX_RERANK_CANDIDATES})")

        with self._lock:
            t_q0 = time.perf_counter()
            q_bgr, q_global, q_local, q_hit = self._extract_bytes_cached_locked(query_bytes, need_bgr=include_vis)
            q_local_t = [torch.transpose(feat, 0, 1) for feat in q_local]
            t_q = time.perf_counter() - t_q0

            t_r0 = time.perf_counter()
            ranked: list[dict[str, Any]] = []
            failed: list[dict[str, Any]] = []
            best_raw_bytes: bytes | None = None
            best_bgr = None
            best_inliers = None
            best_score = -1e18
            cache_hits = 1 if q_hit else 0

            for idx, cand in enumerate(candidates_input, start=1):
                cand_id = str(cand.get("id") or f"cand_{idx}")
                try:
                    if cand.get("image_base64"):
                        c_raw = decode_base64_image(cand["image_base64"])
                    elif cand.get("image_path"):
                        c_raw = self._read_path_bytes(str(cand["image_path"]))
                    else:
                        raise ServiceInputError("Candidate requires image_base64 or image_path")

                    c_bgr, c_global, c_local, c_hit = self._extract_bytes_cached_locked(c_raw, need_bgr=False)
                    if c_hit:
                        cache_hits += 1
                    l2_dist = float(np.sum((q_global - c_global) ** 2))
                    scores, inlier_q, inlier_r = self._matcher.match(q_local_t, c_local)
                    patch_score = -_apply_patch_weights(scores, self._patch_weights)
                    inlier_count = int(sum(kp.shape[0] for kp in inlier_q if kp is not None))

                    row = {
                        "id": cand_id,
                        "source": cand.get("source") or "es_street",
                        "place_name": cand.get("place_name") or cand.get("address") or cand_id,
                        "source_path": cand.get("source_path"),
                        "latitude": cand.get("latitude", cand.get("lat")),
                        "longitude": cand.get("longitude", cand.get("lon")),
                        "es_rank": cand.get("es_rank", idx),
                        "es_score": cand.get("es_score"),
                        "global_l2_distance": round(l2_dist, 5),
                        "patch_netvlad_score": round(float(patch_score), 5),
                        "ransac_inliers": inlier_count,
                        "scale_scores": [round(float(-s), 5) for s in scores],
                    }
                    ranked.append(row)
                    if patch_score > best_score:
                        best_score = patch_score
                        best_bgr = c_bgr
                        best_raw_bytes = c_raw
                        best_inliers = (inlier_q, inlier_r)
                except Exception as exc:
                    failed.append({"id": cand_id, "error": str(exc)})

            if not ranked:
                raise ServiceInputError(f"No valid candidates could be processed: {failed[:3]}")

            ranked.sort(key=lambda c: (c["patch_netvlad_score"], c["ransac_inliers"]), reverse=True)
            if top_k is not None:
                ranked = ranked[: max(1, int(top_k))]
            for fine_rank, row in enumerate(ranked, start=1):
                row["fine_rank"] = fine_rank
            t_r = time.perf_counter() - t_r0

            top1 = ranked[0]
            vis_b64: str | None = None
            t_vis = 0.0
            if include_vis and q_bgr is not None and best_inliers is not None:
                t_v0 = time.perf_counter()
                if best_bgr is None and best_raw_bytes is not None:
                    best_bgr = self._decode_bytes_to_bgr(best_raw_bytes)
                if best_bgr is not None:
                    gps_str = (
                        f"({top1['latitude']:.5f}, {top1['longitude']:.5f})"
                        if isinstance(top1.get("latitude"), (int, float)) and isinstance(top1.get("longitude"), (int, float))
                        else "N/A"
                    )
                    title = (
                        f"Patch-NetVLAD Rerank | ID={top1['id']} | "
                        f"Score={top1['patch_netvlad_score']:.4f} | Inliers={top1['ransac_inliers']} | GPS={gps_str}"
                    )
                    png_bytes = self._render_match_png_bytes(q_bgr, best_bgr, best_inliers[0], best_inliers[1], title)
                    vis_b64 = base64.b64encode(png_bytes).decode("ascii")
                t_vis = time.perf_counter() - t_v0

            return {
                "mode": "candidate_rerank",
                "device": str(self._device),
                "candidate_count": len(candidates_input),
                "valid_count": len(ranked),
                "failed_candidates": failed,
                "cache_hits": cache_hits,
                "timing_sec": {
                    "query_extract": round(t_q, 3),
                    "candidates_rerank_ransac": round(t_r, 3),
                    "visualization_render": round(t_vis, 3),
                },
                "best_match": top1,
                "ranking": ranked,
                "visualization_base64": vis_b64,
            }

    def match_pair(
        self,
        query_bytes: bytes,
        reference_bytes: bytes,
        query_label: str = "Query",
        reference_label: str = "Reference",
        include_vis: bool = True,
    ) -> dict[str, Any]:
        """Directly match two street-view images with multi-scale Patch-NetVLAD + RANSAC."""
        import numpy as np
        import torch

        self.ensure_loaded()

        with self._lock:
            t0 = time.perf_counter()
            q_bgr, q_global, q_local, q_hit = self._extract_bytes_cached_locked(query_bytes, need_bgr=include_vis)
            r_bgr, r_global, r_local, r_hit = self._extract_bytes_cached_locked(reference_bytes, need_bgr=include_vis)
            t_extract = time.perf_counter() - t0

            t1 = time.perf_counter()
            l2_dist = float(np.sum((q_global - r_global) ** 2))
            scores, inlier_q, inlier_r = self._matcher.match(
                [torch.transpose(feat, 0, 1) for feat in q_local],
                r_local,
            )
            patch_score = -_apply_patch_weights(scores, self._patch_weights)
            inlier_count = int(sum(kp.shape[0] for kp in inlier_q if kp is not None))
            t_match = time.perf_counter() - t1

            vis_b64: str | None = None
            t_vis = 0.0
            if include_vis and q_bgr is not None and r_bgr is not None:
                t_v0 = time.perf_counter()
                title = (
                    f"Patch-NetVLAD Pair | {query_label} vs {reference_label} | "
                    f"Score={patch_score:.4f} | Inliers={inlier_count} | L2={l2_dist:.4f}"
                )
                png_bytes = self._render_match_png_bytes(q_bgr, r_bgr, inlier_q, inlier_r, title)
                vis_b64 = base64.b64encode(png_bytes).decode("ascii")
                t_vis = time.perf_counter() - t_v0

            return {
                "mode": "pair_match",
                "device": str(self._device),
                "query_label": query_label,
                "reference_label": reference_label,
                "cache_hits": int(q_hit) + int(r_hit),
                "global_l2_distance": round(l2_dist, 5),
                "patch_netvlad_score": round(float(patch_score), 5),
                "ransac_inliers": inlier_count,
                "scale_scores": [round(float(-s), 5) for s in scores],
                "timing_sec": {
                    "feature_extract": round(t_extract, 3),
                    "patch_match_ransac": round(t_match, 3),
                    "visualization_render": round(t_vis, 3),
                },
                "visualization_base64": vis_b64,
            }
