.PHONY: help up status down test lint validate health demo demo-status bronze secrets

help:
	@echo make up / status / down - Docker Compose
	@echo make test / lint / validate - controles locales
	@echo make health - verificar Airflow y el DAG
	@echo make demo - ejecutar tides_pipeline para el 2024-01-15 UTC
	@echo make demo-status - ver las tareas de la ultima demo
	@echo make bronze - contar archivos y filas del dia de prueba
	@echo make secrets - revisar el historial de Git con Gitleaks

up:
	docker compose up -d

status:
	docker compose ps -a

down:
	docker compose down

test:
	python -m unittest discover -s tests -v

lint:
	ruff check src dags tests

validate: test lint
	docker compose config --quiet

health demo demo-status bronze:
	@python src/demo.py $@

secrets:
	gitleaks git --redact --no-banner --log-opts="HEAD" .
