# Local workflow without Airflow. On Windows run the python commands directly (see README).
.PHONY: install up down unpack bootstrap daily docs lint test reset

THROUGH ?= 2026-06-20

install:
	pip install -r requirements.txt

up:
	docker compose up -d --build

down:
	docker compose down

unpack:
	python -m pipeline unpack

bootstrap:
	python -m pipeline bootstrap --through $(THROUGH)

daily:
	python -m pipeline daily

docs:
	cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir . --port 8081

lint:
	cd dbt && sqlfluff lint models tests

test:
	python -m scripts.check_incremental_matches_full
	cd dbt && dbt test --profiles-dir .

reset:
	python -m pipeline reset
