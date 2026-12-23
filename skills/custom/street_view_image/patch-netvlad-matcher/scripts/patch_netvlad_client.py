"""Zero-dependency HTTP client for the local Patch-NetVLAD street-view inference service."""
from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import socket
from typing import Any
import urllib.error
import urllib.request
from urllib.parse import urlsplit

DEFAULT_BASE_URL = os.getenv("PATCH_NETVLAD_BASE_URL") or "http://172.17.0.1:3131"
DEFAULT_TIMEOUT = int(os.getenv("PATCH_NETVLAD_TIMEOUT", "180"))


class PatchNetVLADClientError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def normalize_base_url(base_url: str | None = None) -> str:
    raw = (base_url or os.getenv("PATCH_NETVLAD_BASE_URL") or DEFAULT_BASE_URL).strip()
    parsed = urlsplit(raw)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"Patch-NetVLAD service URL must be an absolute http(s) URL, got: {raw!r}")
    return raw.rstrip("/")


def encode_image_file(image_path: str | Path) -> str:
    path = Path(image_path)
    if not path.is_file():
        raise FileNotFoundError(f"Image file not found: {image_path}")
    return base64.b64encode(path.read_bytes()).decode("ascii")


class PatchNetVLADClient:
    def __init__(self, base_url: str | None = None, timeout: int = DEFAULT_TIMEOUT) -> None:
        self.base_url = normalize_base_url(base_url)
        self.timeout = int(timeout)
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _request(self, method: str, path: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json; charset=utf-8"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                raw_err = exc.read().decode("utf-8", errors="replace")
                detail = json.loads(raw_err).get("error", raw_err[:300])
            except Exception:
                detail = str(exc)
            raise PatchNetVLADClientError(
                "PATCH_NETVLAD_HTTP_ERROR",
                f"Patch-NetVLAD 服务返回 HTTP {exc.code} ({url}): {detail}",
            ) from exc
        except (TimeoutError, socket.timeout) as exc:
            raise PatchNetVLADClientError(
                "PATCH_NETVLAD_TIMEOUT",
                f"Patch-NetVLAD 服务请求超时 ({url})，首次加载模型与索引可能需要约 30~60 秒",
            ) from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, (TimeoutError, socket.timeout)):
                raise PatchNetVLADClientError(
                    "PATCH_NETVLAD_TIMEOUT",
                    f"Patch-NetVLAD 服务请求超时 ({url})，首次加载模型与索引可能需要约 30~60 秒",
                ) from exc
            raise PatchNetVLADClientError(
                "PATCH_NETVLAD_CONNECTION_FAILED",
                f"无法连接 Patch-NetVLAD 服务 ({url})；请确认已启动 scripts/patch_netvlad_service.py start 且 PATCH_NETVLAD_BASE_URL 可达",
            ) from exc

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health")

    def list_gallery(self) -> dict[str, Any]:
        return self._request("GET", "/gallery")

    def add_reference(
        self,
        image_path: str | Path,
        place_name: str,
        latitude: float | None = None,
        longitude: float | None = None,
        note: str = "",
        ref_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "image_base64": encode_image_file(image_path),
            "place_name": place_name,
            "note": note,
        }
        if latitude is not None:
            payload["latitude"] = latitude
        if longitude is not None:
            payload["longitude"] = longitude
        if ref_id:
            payload["id"] = ref_id
        return self._request("POST", "/gallery/add", payload)

    def remove_reference(self, ref_id: str) -> dict[str, Any]:
        return self._request("POST", "/gallery/remove", {"id": ref_id})

    def localize_local(self, query_image: str | Path, top_k: int = 5, include_vis: bool = True) -> dict[str, Any]:
        return self._request(
            "POST",
            "/localize",
            {
                "image_base64": encode_image_file(query_image),
                "top_k": int(top_k),
                "include_vis": bool(include_vis),
            },
        )

    def rerank_candidates(
        self,
        query_image: str | Path,
        candidates: list[dict[str, Any]],
        top_k: int | None = None,
        include_vis: bool = True,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "query_image_base64": encode_image_file(query_image),
            "candidates": candidates,
            "include_vis": bool(include_vis),
        }
        if top_k is not None:
            payload["top_k"] = int(top_k)
        return self._request("POST", "/rerank", payload)

    def match_pair(
        self,
        query_image: str | Path,
        reference_image: str | Path,
        query_label: str = "Query",
        reference_label: str = "Reference",
        include_vis: bool = True,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/match_pair",
            {
                "query_image_base64": encode_image_file(query_image),
                "reference_image_base64": encode_image_file(reference_image),
                "query_label": query_label,
                "reference_label": reference_label,
                "include_vis": bool(include_vis),
            },
        )
