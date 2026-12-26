# =============================================================================
# Real-Time FinTech CDC Lakehouse & Fraud Engine — Developer Makefile
# =============================================================================

.DEFAULT_GOAL := help

COMPOSE        ?= docker compose
PYTEST         ?= pytest
DBT_DIR        := /app/analytics/dbt_fintech
PRODUCER_ARGS  ?= --mode batch --accounts 10 --merchants 5 --txns 40 --late-txns 5 --fraud-bursts 1 --duplicates 10 --malformed 5 --seed 42
CORE_SERVICES  := postgres kafka debezium minio minio-init iceberg-rest

.PHONY: help validate-compose build up down down-clean register-cdc seed-chaos \
        stream-logs analytics reconcile test-unit test-e2e test-chaos stats

help: ## Show this help message with all available targets
	@awk 'BEGIN {FS = ":.*##"; printf "\n\033[1mFinTech CDC Lakehouse & Fraud Engine\033[0m\n\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } END { printf "\n" }' $(MAKEFILE_LIST)

validate-compose: ## Validate docker-compose.yml, RAM budget (< 9 GB), healthchecks & KRaft mode
	$(COMPOSE) config -q
	@python3 -c 'import json, subprocess; \
		cfg = json.loads(subprocess.check_output(["docker", "compose", "config", "--format", "json"])); \
		svcs = cfg["services"]; \
		assert "zookeeper" not in svcs, "Zookeeper forbidden (KRaft mode only)"; \
		missing_mem = [n for n, s in svcs.items() if s.get("mem_limit") is None]; \
		assert not missing_mem, f"Missing mem_limit: {missing_mem}"; \
		missing_hc = [n for n, s in svcs.items() if n != "minio-init" and "healthcheck" not in s]; \
		assert not missing_hc, f"Missing healthcheck: {missing_hc}"; \
		[print("  %-18s mem_limit=%4.0f MB  healthcheck=%s" % (n, int(s["mem_limit"])/(1024*1024), "healthcheck" in s)) for n, s in svcs.items()]; \
		total_mb = sum(int(s["mem_limit"]) / (1024 * 1024) for s in svcs.values()); \
		steady_mb = sum(int(s["mem_limit"]) / (1024 * 1024) for n, s in svcs.items() if n != "minio-init"); \
		print("Steady-state mem_limit: %.1f MB | Peak w/ init: %.1f MB (< 9000 MB)" % (steady_mb, total_mb)); \
		assert total_mb < 9000, f"RAM budget exceeded: {total_mb:.1f} MB >= 9000 MB"'

build: ## Build custom Docker images (spark-streaming, chaos-producer, analytics)
	$(COMPOSE) build spark-streaming chaos-producer analytics

up: ## Start full stack and wait until all services report healthy
	$(COMPOSE) up -d $(CORE_SERVICES)
	@for svc in postgres kafka debezium minio iceberg-rest; do \
		echo "Waiting for fintech-$$svc to become healthy..."; \
		timeout 150 bash -c "until [ \"\$$(docker inspect -f '{{.State.Health.Status}}' fintech-$$svc)\" = 'healthy' ]; do sleep 3; done"; \
		echo "  fintech-$$svc is healthy"; \
	done
	@test "$$(docker inspect -f '{{.State.ExitCode}}' fintech-minio-init)" = "0"
	$(COMPOSE) up -d spark-streaming chaos-producer analytics
	@for svc in spark-streaming chaos-producer analytics; do \
		echo "Waiting for fintech-$$svc to become healthy..."; \
		timeout 180 bash -c "until [ \"\$$(docker inspect -f '{{.State.Health.Status}}' fintech-$$svc)\" = 'healthy' ]; do sleep 3; done"; \
		echo "  fintech-$$svc is healthy"; \
	done
	@echo "All services are up and healthy!"

down: ## Stop all containers while preserving volumes & Spark checkpoints
	$(COMPOSE) down --remove-orphans

down-clean: ## Stop all containers and wipe named volumes (full clean reset)
	$(COMPOSE) down -v --remove-orphans

register-cdc: ## Register Debezium PostgreSQL CDC connector idempotently and verify RUNNING
	chmod +x infra/debezium/register-connector.sh
	./infra/debezium/register-connector.sh

seed-chaos: ## Run deterministic Chaos Producer batch (valid, late, fraud burst, dupes, poison pills)
	$(COMPOSE) run --rm chaos-producer python3 -m producer.chaos_producer $(PRODUCER_ARGS)

stream-logs: ## Tail PySpark Structured Streaming logs
	$(COMPOSE) logs -f --tail=100 spark-streaming

analytics: ## Resolve Iceberg REST snapshots into DuckDB, run dbt models, and run dbt tests
	$(COMPOSE) exec -T analytics python3 /app/analytics/resolve_iceberg_views.py
	$(COMPOSE) exec -T analytics dbt run --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)
	$(COMPOSE) exec -T analytics dbt test --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)

reconcile: ## Run zero-variance Decimal(18,4) Financial Reconciliation Gate (PG vs. dbt Gold)
	$(COMPOSE) exec -T analytics python3 /app/analytics/reconcile.py

test-unit: ## Run fast offline unit tests (88 tests — runs in analytics container or host)
	@if [ "$$(docker inspect -f '{{.State.Running}}' fintech-analytics 2>/dev/null)" = "true" ]; then \
		$(COMPOSE) exec -T analytics pytest /app/tests/test_unit_transformations.py -v; \
	else \
		PYTHONPATH=. $(PYTEST) tests/test_unit_transformations.py -v; \
	fi

test-e2e: ## Run live unmocked E2E CDC -> Iceberg -> dbt Gold -> Reconciliation tests
	PYTHONPATH=. $(PYTEST) tests/test_cdc_pipeline_e2e.py -v -s

test-chaos: ## Run live mid-stream SIGKILL crash/recovery & chaos pytest suite
	PYTHONPATH=. $(PYTEST) tests/test_chaos_and_recovery.py -v -s

stats: ## Show live Docker container memory & CPU usage
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}"
