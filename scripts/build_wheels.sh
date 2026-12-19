#!/usr/bin/env bash
# Build Linux / macOS release wheels (bundling `fast-logd` binary inside each wheel).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "=== 1. Building release fast-logd daemon ==="
cargo build --release -p fast-logd --bin fast-logd

echo "=== 2. Staging fast-logd into wheel_data/scripts/ & cleaning __pycache__ ==="
rm -rf "$ROOT/python/fast_logd/__pycache__" "$ROOT/python/fast_logd"/*.so
mkdir -p "$ROOT/wheel_data/scripts"
cp "$ROOT/target/release/fast-logd" "$ROOT/wheel_data/scripts/fast-logd"
chmod +x "$ROOT/wheel_data/scripts/fast-logd"

echo "=== 3. Building release wheels via maturin ==="
mkdir -p "$ROOT/dist"
ARGS=(build --release --out "$ROOT/dist")
VERSIONS=("${@}")
if [ ${#VERSIONS[@]} -eq 0 ]; then
    VERSIONS=(3.10 3.11 3.12 3.13 3.14 3.14t 3.15 3.15t)
fi
for ver in "${VERSIONS[@]}"; do
    if py="$(uv python find "$ver" 2>/dev/null)"; then
        echo "  Found Python $ver -> $py"
        ARGS+=(-i "$py")
    fi
done

maturin "${ARGS[@]}"
ls -lh "$ROOT/dist"/*.whl
