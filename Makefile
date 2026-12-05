.PHONY: install install-dev etl test lint type coverage audit dashboard tf-fmt tf-validate clean

install:
	python -m venv .venv
	.venv/bin/pip install -r requirements.txt

install-dev:
	python -m venv .venv
	.venv/bin/pip install -r requirements-dev.txt

etl:
	.venv/bin/python -m src.etl

test:
	.venv/bin/python -m pytest -q

lint:
	.venv/bin/ruff check src app.py tests
	.venv/bin/ruff format --check src app.py tests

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
