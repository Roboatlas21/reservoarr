#!/usr/bin/env bash
# Release and CI entry point. Keep the tag workflow's filename and timestamp.
# Run python3 tools/build_zip.py for a local Reservoarr Failover ZIP.
set -euo pipefail

: "${VERSION:?VERSION must be set (e.g. 6.13.0)}"
: "${SOURCE_DATE_EPOCH:?SOURCE_DATE_EPOCH must be set}"
exec python3 tools/build_zip.py
