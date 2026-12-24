#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUNTIME_DIR="$REPO_ROOT/.runtime/patch_netvlad"
VENDOR_DIR="$REPO_ROOT/services/patch_netvlad/vendor"
EXTERNAL_DEMO_DIR="${PATCH_NETVLAD_DEMO_DIR:-$REPO_ROOT/../patch-netvlad-demo}"
REQ_FILE="$REPO_ROOT/services/patch_netvlad/requirements.txt"

mkdir -p "$RUNTIME_DIR"

# 1. Resolve Patch-NetVLAD codebase + pretrained weights (bundled vendor first unless explicitly overridden)
if [[ -n "${PATCH_NETVLAD_DEMO_DIR:-}" && -d "$PATCH_NETVLAD_DEMO_DIR/patchnetvlad" ]]; then
  CODE_DIR="$(cd "$PATCH_NETVLAD_DEMO_DIR" && pwd)"
elif [[ -d "$VENDOR_DIR/patchnetvlad" ]]; then
  CODE_DIR="$VENDOR_DIR"
elif [[ -d "$EXTERNAL_DEMO_DIR/patchnetvlad" ]]; then
  CODE_DIR="$(cd "$EXTERNAL_DEMO_DIR" && pwd)"
else
  echo "[ERROR] 未找到 Patch-NetVLAD 源码目录（已检查 $VENDOR_DIR 与 $EXTERNAL_DEMO_DIR）。" >&2
  exit 1
fi

ln -sfn "$CODE_DIR" "$RUNTIME_DIR/patchnetvlad_repo"

# 2. Resolve or bootstrap Python virtual environment
if [[ -x "$RUNTIME_DIR/venv/bin/python" ]]; then
  echo "Reusing existing venv: $RUNTIME_DIR/venv"
elif [[ -x "$EXTERNAL_DEMO_DIR/.venv/bin/python" ]]; then
  ln -sfn "$EXTERNAL_DEMO_DIR/.venv" "$RUNTIME_DIR/venv"
  echo "Linked external venv: $EXTERNAL_DEMO_DIR/.venv"
else
  PYTHON_BIN="${PATCH_NETVLAD_PYTHON:-python3}"
  echo "Creating fresh Patch-NetVLAD venv at $RUNTIME_DIR/venv using $PYTHON_BIN ..."
  "$PYTHON_BIN" -m venv "$RUNTIME_DIR/venv"
  "$RUNTIME_DIR/venv/bin/pip" install --upgrade pip
  "$RUNTIME_DIR/venv/bin/pip" install -r "$REQ_FILE"
fi

# 3. Initialize default local reference gallery if absent
GALLERY_DIR="$RUNTIME_DIR/reference_db"
if [[ ! -f "$GALLERY_DIR/metadata.json" && -d "$CODE_DIR/demo_data/reference_db" ]]; then
  mkdir -p "$GALLERY_DIR"
  cp -a "$CODE_DIR/demo_data/reference_db/." "$GALLERY_DIR/"
fi

echo "Patch-NetVLAD runtime initialized at $RUNTIME_DIR"
echo "  venv:    $RUNTIME_DIR/venv"
echo "  repo:    $RUNTIME_DIR/patchnetvlad_repo -> $CODE_DIR"
echo "  gallery: $GALLERY_DIR"
