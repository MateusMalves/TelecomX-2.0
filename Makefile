.PHONY: install etl test dashboard tf-fmt tf-validate clean

install:
	python -m venv .venv
	.venv/bin/pip install -r requirements.txt

etl:
	.venv/bin/python -m src.etl

test:
	.venv/bin/python -m pytest -q

dashboard:
	.venv/bin/streamlit run app.py

tf-fmt:
	cd terraform && terraform fmt -recursive

tf-validate:
	cd terraform && terraform init -backend=false && terraform validate

clean:
	rm -rf data/silver data/gold
