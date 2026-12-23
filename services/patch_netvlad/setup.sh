#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUNTIME_DIR="$REPO_ROOT/.runtime/patch_netvlad"
DEMO_DIR="${PATCH_NETVLAD_DEMO_DIR:-$REPO_ROOT/../patch-netvlad-demo}"

mkdir -p "$RUNTIME_DIR"

if [[ ! -d "$DEMO_DIR/patchnetvlad" ]]; then
  echo "[ERROR] 未找到 Patch-NetVLAD 目录：$DEMO_DIR" >&2
  echo "请设置 PATCH_NETVLAD_DEMO_DIR 指向包含 patchnetvlad/、pretrained_models/ 与 .venv/ 的目录。" >&2
  exit 1
fi

ln -sfn "$DEMO_DIR" "$RUNTIME_DIR/patchnetvlad_repo"

if [[ -x "$DEMO_DIR/.venv/bin/python" ]]; then
  ln -sfn "$DEMO_DIR/.venv" "$RUNTIME_DIR/venv"
else
  echo "[ERROR] 未找到虚拟环境：$DEMO_DIR/.venv/bin/python" >&2
  exit 1
fi

GALLERY_DIR="$RUNTIME_DIR/reference_db"
if [[ ! -f "$GALLERY_DIR/metadata.json" && -d "$DEMO_DIR/demo_data/reference_db" ]]; then
  mkdir -p "$GALLERY_DIR"
  cp -a "$DEMO_DIR/demo_data/reference_db/." "$GALLERY_DIR/"
fi

echo "Patch-NetVLAD runtime initialized at $RUNTIME_DIR"
echo "  venv:    $RUNTIME_DIR/venv"
echo "  repo:    $RUNTIME_DIR/patchnetvlad_repo"
echo "  gallery: $GALLERY_DIR"
