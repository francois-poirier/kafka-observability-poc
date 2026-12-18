#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" == "--volumes" ]]; then
  podman compose down -v
else
  podman compose down
fi
