.DEFAULT_GOAL := help

-include .env

START ?= 2023-01-01
END ?= 2023-04-01
FORCE ?= false
QUALITY ?= enforce
AIRFLOW_ADMIN_USER ?= admin
AIRFLOW_ADMIN_PASSWORD ?= admin
AIRFLOW_WEBSERVER_HOST_PORT ?= 8080
DASHBOARD_HOST_PORT ?= 8501
ANALYTICS_DB_NAME ?= analytics
ANALYTICS_DB_USER ?= analytics
SERVICE ?=
ARGS ?=

COMPOSE := docker compose
TEST_COMPOSE := POSTGRES_HOST_PORT=0 docker compose -p chicago-taxi-test
RUFF_IMAGE := python:3.13.7-slim@sha256:5f55cdf0c5d9dc1a415637a5ccc4a9e18663ad203673173b8cda8f8dcacef689
RUFF := docker run --rm -v "$(CURDIR)":/w -w /w -e RUFF_CACHE_DIR=/tmp/ruff $(RUFF_IMAGE) bash -c

.PHONY: help up run quick test lint format ps logs psql down clean

help: ## list the available targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-8s %s\n", $$1, $$2}'

up: ## build the image and start the stack, waiting until every service is healthy
	$(COMPOSE) up -d --build --wait

run: up ## run the pipeline on START..END (default Q1 2023, END exclusive; FORCE=true, QUALITY=warn)
	$(COMPOSE) exec -T \
		-e AIRFLOW_ADMIN_USER="$(AIRFLOW_ADMIN_USER)" \
		-e AIRFLOW_ADMIN_PASSWORD="$(AIRFLOW_ADMIN_PASSWORD)" \
		-e AIRFLOW_UI_URL="http://localhost:$(AIRFLOW_WEBSERVER_HOST_PORT)" \
		airflow-webserver python -m taxi_pipeline.trigger \
		--start $(START) --end $(END) $(if $(filter true,$(FORCE)),--force,) \
		$(if $(filter warn,$(QUALITY)),--quality-warn-only,)
	@echo "dashboard: http://localhost:$(DASHBOARD_HOST_PORT)"

quick: ## run the pipeline on the first week of 2023 only
	$(MAKE) run START=2023-01-01 END=2023-01-08

test: ## run the test suite in an isolated compose project (ARGS passes pytest options)
	$(TEST_COMPOSE) up -d --wait postgres
	$(TEST_COMPOSE) run --rm --no-deps -v "$(CURDIR)":/opt/project:ro -w /opt/project \
		--entrypoint python airflow-scheduler -m pytest $(ARGS); \
	status=$$?; $(TEST_COMPOSE) down -v --remove-orphans; exit $$status

lint: ## check lint and formatting with ruff
	$(RUFF) 'pip install -q --root-user-action=ignore ruff==0.17.7 && ruff check . && ruff format --check .'

format: ## apply ruff fixes and formatting
	$(RUFF) 'pip install -q --root-user-action=ignore ruff==0.17.7 && ruff check --fix . && ruff format .'

ps: ## show the stack services
	$(COMPOSE) ps -a

logs: ## follow logs (SERVICE=airflow-scheduler to pick one)
	$(COMPOSE) logs -f --tail=200 $(SERVICE)

psql: ## open psql on the analytics database
	$(COMPOSE) exec postgres psql -U $(ANALYTICS_DB_USER) -d $(ANALYTICS_DB_NAME)

down: ## stop the stack, keeping its data
	$(COMPOSE) down

clean: ## stop the stack and delete its volumes (lake, databases, logs)
	$(COMPOSE) down -v --remove-orphans
