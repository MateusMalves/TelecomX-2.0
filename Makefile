.PHONY: install install-dev install-spark etl etl-spark test test-spark lint type coverage audit dashboard tf-fmt tf-validate clean

install:
	python -m venv .venv
	.venv/bin/pip install -r requirements.txt

install-dev:
	python -m venv .venv
	.venv/bin/pip install -r requirements-dev.txt

etl:
	.venv/bin/python -m src.etl

install-spark:
	.venv/bin/pip install -r requirements-spark.txt

# Local Spark run of the Glue ETL (needs Java 17; no AWS involved).
etl-spark:
	.venv/bin/python terraform/files/glue_etl.py --input data/raw/TelecomX_Data.json --silver-path data/spark/silver --gold-path data/spark/gold

test-spark:
	.venv/bin/python -m pytest -q -m spark

test:
	.venv/bin/python -m pytest -q

lint:
	.venv/bin/ruff check src app.py tests terraform/files/glue_etl.py
	.venv/bin/ruff format --check src app.py tests terraform/files/glue_etl.py

type:
	.venv/bin/mypy src/etl.py src/quality.py

coverage:
	.venv/bin/python -m pytest -q --cov=src.etl --cov=src.quality --cov-fail-under=90 --cov-report=term-missing

audit:
	.venv/bin/pip-audit -r requirements.txt

dashboard:
	.venv/bin/streamlit run app.py

tf-fmt:
	cd terraform && terraform fmt -recursive

tf-validate:
	cd terraform && terraform init -backend=false && terraform validate

clean:
	rm -rf data/silver data/gold
