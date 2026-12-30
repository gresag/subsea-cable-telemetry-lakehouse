.PHONY: infra-up infra-down init-storage run-producers run-pipeline test-all lint

infra-up:
	docker compose up -d
	@echo "Waiting for Azurite & Kafka to initialize..."
	@sleep 5
	python scripts/init_azurite_containers.py

infra-down:
	docker compose down -v

init-storage:
	python scripts/init_azurite_containers.py

run-producers:
	python src/producers/das_telemetry_producer.py & \
	python src/producers/ais_vessel_producer.py & \
	wait

run-pipeline:
	@echo "Starting telemetry producers and Bronze/Silver Spark streaming..."
	python src/producers/das_telemetry_producer.py & \
	python src/producers/ais_vessel_producer.py & \
	python src/spark_jobs/bronze_stream_ingest.py & \
	python src/spark_jobs/silver_spatial_correlator.py & \
	wait
	cd dbt_warehouse && dbt build

test-all:
	pytest tests/ -v
	ruff check src/ tests/ scripts/ config/
	cd dbt_warehouse && dbt build

lint:
	ruff check src/ tests/ scripts/ config/
	sqlfluff lint dbt_warehouse/models/ dbt_warehouse/tests/ --dialect duckdb
