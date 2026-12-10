PY = .venv/bin/python
COMPOSE = docker compose -p streamops-ai
QUARTO ?= quarto

.PHONY: bootstrap doctor start dashboard test demo eval eval-live reset stop docs
bootstrap:
	uv sync --locked --python 3.12

doctor:
	$(PY) -m streamops doctor

start:
	$(COMPOSE) up -d --wait
	$(MAKE) dashboard

dashboard:
	$(PY) -m streamlit run app.py --server.address=127.0.0.1 --server.port=8517 --browser.gatherUsageStats=false --server.headless=true

test:
	$(PY) -m pytest -q

demo:
	$(PY) -m streamops replay

eval:
	$(PY) -m streamops.evaluations

eval-live:
	$(PY) -m streamops.evaluations --live

reset:
	$(PY) -m streamops reset

stop:
	$(COMPOSE) down

docs:
	@tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	$(QUARTO) render index.qmd --to typst --output streamops-technical-report.pdf --output-dir "$$tmp" && \
	cp "$$tmp/streamops-technical-report.pdf" docs/
