# Local Patch-NetVLAD Street-View Service

Standalone HTTP service wrapping Patch-NetVLAD (CVPR 2021) multi-scale local patch matching + RANSAC geometric verification for DeerFlow street-view skills.

## Capabilities

- **Local reference gallery localization (`POST /localize`)**: Global NetVLAD Faiss coarse retrieval + multi-scale Patch-NetVLAD + RANSAC fine reranking + visual match PNG.
- **External candidate set geometric reranking (`POST /rerank`)**: Reranks candidate street-view images retrieved from Elasticsearch (`street` index) or any external source with Patch-NetVLAD + RANSAC and produces a visual match PNG.
- **Direct image pair verification (`POST /match_pair`)**: Computes global L2 distance, multi-scale Patch-NetVLAD score, RANSAC inliers, and visual match PNG for any two street-view images.
- **Local reference gallery management (`GET /gallery`, `POST /gallery/add`, `POST /gallery/remove`)**: Incrementally inspect, add, or remove reference street-view images in `.runtime/patch_netvlad/reference_db`.

## Setup and Run

```bash
bash services/patch_netvlad/setup.sh
python3 scripts/patch_netvlad_service.py start
python3 scripts/patch_netvlad_service.py status
python3 scripts/patch_netvlad_service.py stop
```

Default listeners: `127.0.0.1:3131` and `172.17.0.1:3131` (`PATCH_NETVLAD_BIND_HOST` / `PATCH_NETVLAD_BIND_PORT`).
For Docker sandboxes, set `sandbox.environment.PATCH_NETVLAD_BASE_URL: http://172.17.0.1:3131`.

Runs on CPU out-of-the-box using `demo_cpu.ini` and `mapillary_WPCA512.pth.tar`; set `PATCH_NETVLAD_USE_CUDA=1` when CUDA is available.

## Tests

```bash
.runtime/patch_netvlad/venv/bin/python -m unittest discover -s services/patch_netvlad/tests -v
```
