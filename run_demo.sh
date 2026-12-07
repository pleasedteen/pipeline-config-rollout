#!/usr/bin/env bash
# 一键端到端演练：在 80 秒内复现全部关键场景并输出可读报告。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
exec python3 scripts/demo.py "$@"
