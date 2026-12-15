.PHONY: install web demo serve test lint bench wheel
PY := .venv/bin/python

install:            ## Python environment and web dependencies
	python3.12 -m venv .venv
	$(PY) -m pip install -e ".[local,web,dev]"
	cd frontend && npm ci

web:                ## Build the dashboard
	cd frontend && npm run build

demo:               ## The whole story in the terminal
	.venv/bin/tiryaq demo

serve:              ## Dashboard with a live feed at http://127.0.0.1:8000
	.venv/bin/tiryaq --data data/live serve --live

test:
	.venv/bin/pytest -q

lint:
	.venv/bin/ruff check .

bench:              ## Heal against full rebuild
	.venv/bin/tiryaq bench --rows 2000000

wheel:              ## What the Databricks bundle deploys
	$(PY) -m build --wheel
