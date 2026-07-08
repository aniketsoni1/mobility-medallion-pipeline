# Convenience targets for local development.
# Usage: make pipeline        (live APIs)
#        make pipeline-offline (bundled sample data, no network needed)

PY ?= python

.PHONY: install test bronze silver gold pipeline bronze-offline pipeline-offline clean

install:
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -r requirements.txt

test:
	$(PY) -m pytest

bronze:
	$(PY) -m src.bronze_ingest

bronze-offline:
	$(PY) -m src.bronze_ingest --offline

silver:
	$(PY) -m src.silver_clean

gold:
	$(PY) -m src.gold_aggregate

pipeline: bronze silver gold

pipeline-offline: bronze-offline silver gold

clean:
	rm -rf data logs .pytest_cache
	find . -type d -name __pycache__ -exec rm -rf {} +
