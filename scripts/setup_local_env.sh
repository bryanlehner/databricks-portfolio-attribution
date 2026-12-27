#!/usr/bin/env bash
# Creates an isolated local Spark + Delta environment (Linux, macOS or WSL).
# Java (Eclipse Temurin 21) is unpacked inside it, so nothing is installed system-wide.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="${LF_VENV:-$HOME/.venvs/lehner-finance}"

if [ ! -x "$VENV/bin/python" ]; then
  mkdir -p "$(dirname "$VENV")"
  # Debian/Ubuntu may lack ensurepip; fall back to bootstrapping pip.
  python3 -m venv "$VENV" >/dev/null 2>&1 || python3 -m venv --clear --without-pip "$VENV"
fi
if ! "$VENV/bin/python" -m pip --version >/dev/null 2>&1; then
  GET_PIP="$(mktemp -d)/get-pip.py"
  curl -fsSL https://bootstrap.pypa.io/get-pip.py -o "$GET_PIP"
  "$VENV/bin/python" "$GET_PIP" -q
fi
"$VENV/bin/python" -m pip install -q -r "$ROOT/requirements-dev.txt"

if [ ! -x "$VENV/java/bin/java" ]; then
  case "$(uname -s)" in Darwin) OS=mac ;; *) OS=linux ;; esac
  case "$(uname -m)" in arm64 | aarch64) ARCH=aarch64 ;; *) ARCH=x64 ;; esac
  "$VENV/bin/python" "$ROOT/scripts/fetch_java.py" "$OS" "$ARCH" "$VENV/java"
fi

"$VENV/java/bin/java" -version
"$VENV/bin/python" -m pip list 2>/dev/null | grep -iE "^(pyspark|delta-spark|pytest|pandas) "
