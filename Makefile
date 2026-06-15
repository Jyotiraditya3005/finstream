.PHONY: help up down build logs producer bronze silver dbt-run dbt-test airflow health clean

SHELL := /bin/bash

help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nFinStream Makefile\n\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} \
	/^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

# ── Infrastructure ──────────────────────────────────────────
up: ## Start all 7 services
	docker compose up -d
	@echo "Waiting for Kafka..."
	@timeout 120 bash -c 'until docker compose exec -T kafka \
		kafka-broker-api-versions --bootstrap-server localhost:9092 &>/dev/null; do sleep 5; done'
	@echo "✅ FinStream stack is up"

down: ## Stop all services
	docker compose down -v

build: ## Build all Docker images
	docker compose build --parallel

logs: ## Follow logs for all services
	docker compose logs -f --tail=50

logs-api: ## Follow API logs
	docker compose logs -f api

logs-spark: ## Follow Spark logs
	docker compose logs -f spark-master spark-worker

# ── Pipeline ────────────────────────────────────────────────
init-topics: ## Create Kafka topics
	docker compose exec -T kafka python /opt/apps/ingestion/producers/financial_producer.py --mode init-topics

producer: ## Run load test producer (10K eps, 60s)
	docker compose exec -T kafka python /opt/apps/ingestion/producers/financial_producer.py \
		--mode load-test --eps 10000 --duration 60

producer-single: ## Produce a single test event
	docker compose exec -T kafka python /opt/apps/ingestion/producers/financial_producer.py --mode single

bronze: ## Submit Bronze ingestion Spark job
	docker compose exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		--packages io.delta:delta-core_2.12:2.4.0 \
		/opt/spark-apps/jobs/bronze_ingestion.py

silver: ## Submit Silver processing Spark job
	docker compose exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/spark-apps/jobs/silver_processing.py

maintain: ## Run Delta OPTIMIZE + VACUUM
	docker compose exec spark-master spark-submit \
		/opt/spark-apps/jobs/delta_maintenance.py --mode all

# ── dbt ─────────────────────────────────────────────────────
dbt-deps: ## Install dbt packages
	cd dbt_models && dbt deps --profiles-dir .

dbt-run: ## Run all dbt models
	cd dbt_models && dbt run --profiles-dir . --target prod

dbt-test: ## Run all dbt tests (100% coverage)
	cd dbt_models && dbt test --profiles-dir . --store-failures --target prod

dbt-docs: ## Generate and serve dbt docs
	cd dbt_models && dbt docs generate --profiles-dir . && dbt docs serve --port 8090

dbt-run-silver: ## Run silver models only
	cd dbt_models && dbt run --select tag:silver --profiles-dir . --target prod

dbt-run-gold: ## Run gold models only
	cd dbt_models && dbt run --select tag:gold --profiles-dir . --target prod

# ── Airflow ─────────────────────────────────────────────────
airflow-init: ## Initialise Airflow DB and create admin user
	docker compose exec airflow-webserver airflow db migrate
	docker compose exec airflow-webserver airflow users create \
		--username admin --password admin \
		--firstname FinStream --lastname Admin \
		--role Admin --email admin@finstream.io

airflow-trigger: ## Manually trigger the pipeline DAG
	docker compose exec airflow-scheduler airflow dags trigger finstream_pipeline

airflow-backfill: ## Trigger backfill for date range (use START=2024-01-01 END=2024-01-31)
	docker compose exec airflow-scheduler airflow dags trigger finstream_backfill \
		--conf '{"start_date":"$(START)","end_date":"$(END)"}'

# ── API ─────────────────────────────────────────────────────
health: ## Check API health
	curl -s http://localhost:8000/health | python -m json.tool

pipeline-health: ## Check full pipeline health
	curl -s http://localhost:8000/pipeline/health | python -m json.tool

# ── Snowflake ────────────────────────────────────────────────
snowflake-setup: ## Run Snowflake RBAC + schema setup
	snowsql -f scripts/snowflake_setup.sql

# ── Tests & Lint ─────────────────────────────────────────────
lint: ## Run ruff linter
	ruff check .

test: ## Run unit tests with coverage
	pytest tests/ -v --cov=api --cov-report=term-missing --cov-fail-under=80

ci-check: ## Run full CI health check locally
	python scripts/ci_health_check.py \
		--kafka-bootstrap localhost:9092 \
		--schema-registry http://localhost:8081

# ── Cleanup ──────────────────────────────────────────────────
clean: ## Remove all containers, volumes, and generated files
	docker compose down -v --remove-orphans
	docker system prune -f
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true
	rm -rf dbt_models/target dbt_models/dbt_packages

# ── Monitoring ───────────────────────────────────────────────
prometheus: ## Open Prometheus UI
	open http://localhost:9090 || start http://localhost:9090

grafana: ## Open Grafana (admin/finstream)
	open http://localhost:3001 || start http://localhost:3001

# ── Benchmarks ───────────────────────────────────────────────
benchmark: ## Run standalone Kafka throughput benchmark (10K eps, 60s)
	python benchmarks/kafka_benchmark.py --eps 10000 --duration 60

benchmark-locust: ## Run Locust load test (10 users, 60s)
	locust -f benchmarks/kafka_benchmark.py --headless -u 10 -r 2 -t 60s \
		--host http://localhost:9092

# ── Schema Evolution ─────────────────────────────────────────
schema-evolution: ## Run schema evolution demo (v1 → v2)
	python ingestion/schemas/schema_evolution_demo.py

# ── Snowflake Ingestion ──────────────────────────────────────
snowflake-copy: ## Trigger COPY INTO for today's data
	python scripts/snowflake_ingestion.py --strategy copy-into

snowflake-pipe: ## Print Snowpipe setup SQL
	python scripts/snowflake_ingestion.py --strategy setup-pipe

# ── Auth ─────────────────────────────────────────────────────
get-token: ## Get JWT token (analyst role)
	curl -s -X POST http://localhost:8000/auth/token \
		-d "username=analyst&password=finstream-analyst" \
		-H "Content-Type: application/x-www-form-urlencoded" | python -m json.tool
