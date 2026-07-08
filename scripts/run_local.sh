#!/usr/bin/env bash
# Run the full Medallion pipeline locally.
# Usage:
#   ./scripts/run_local.sh            # live APIs
#   ./scripts/run_local.sh --offline  # bundled sample data (no network)
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -d .venv ]; then
  echo ">> Creating virtual environment ..."
  python3 -m venv .venv
fi
# shellcheck disable=SC1091
source .venv/bin/activate

pip install -q -r requirements.txt

echo ">> Running unit tests ..."
python -m pytest

echo ">> Bronze (ingest) ..."
python -m src.bronze_ingest "$@"

echo ">> Silver (clean + conform) ..."
python -m src.silver_clean

echo ">> Gold (aggregate) ..."
python -m src.gold_aggregate

echo ">> Done. Gold outputs:"
ls -lh data/gold/
