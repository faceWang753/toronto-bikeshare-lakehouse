SHELL := /bin/bash

# One catalog configuration for the services, the fixture loader and dbt.
export PYICEBERG_CATALOG__DEFAULT__TYPE ?= sql
export PYICEBERG_CATALOG__DEFAULT__URI ?= sqlite:///$(CURDIR)/data/catalog.db
export PYICEBERG_CATALOG__DEFAULT__WAREHOUSE ?= file://$(CURDIR)/data/warehouse
export DUCKDB_PATH ?= $(CURDIR)/data/bikeshare.duckdb
export DBT_PROFILES_DIR ?= $(CURDIR)/transform

SERVICES := producer sink reference

.PHONY: install dirs up down run stop status logs transform dashboard test lint fixture ci clean

install:
	pip install -e ".[dev]"

dirs:
	@mkdir -p data/logs data/warehouse data/pids

up: dirs
	docker compose up -d --wait

down:
	docker compose down

run: up
	@for s in $(SERVICES); do \
		nohup python -m bikeshare.$$s > data/logs/$$s.log 2>&1 & echo $$! > data/pids/$$s.pid; \
		echo "started $$s (pid $$(cat data/pids/$$s.pid))"; \
	done

stop:
	@for s in $(SERVICES); do \
		if [ -f data/pids/$$s.pid ]; then kill $$(cat data/pids/$$s.pid) 2>/dev/null && echo "stopped $$s"; rm -f data/pids/$$s.pid; fi; \
	done

status:
	@for s in $(SERVICES); do \
		if [ -f data/pids/$$s.pid ] && kill -0 $$(cat data/pids/$$s.pid) 2>/dev/null; then echo "$$s: running"; else echo "$$s: stopped"; fi; \
	done

logs:
	tail -n 20 -f data/logs/*.log

transform: dirs
	cd transform && dbt build

dashboard:
	streamlit run dashboard/app.py

test:
	pytest -q

lint:
	ruff check .
	ruff format --check .

fixture: dirs
	python scripts/load_fixture.py

ci: lint test fixture transform

clean:
	rm -rf data transform/target transform/logs
