PYTHON ?= python3
CONFIG ?= baseline
CONCURRENCY ?= 4
REPEATS ?= 2
RESULTS ?= reports/results
COMPOSE = CONFIG=$(CONFIG) docker compose

.PHONY: env up health seed test eval dev load release down clean rebuild-memory local-model

env:
	$(PYTHON) tools/init_env.py

up: env
	$(COMPOSE) up --build -d --wait

health: env
	$(PYTHON) -m nimbus.cli health

seed: env
	$(PYTHON) -m nimbus.cli seed

rebuild-memory: env
	$(PYTHON) -m nimbus.cli rebuild-memory

test:
	$(PYTHON) tools/validate_data.py
	$(PYTHON) -m pytest -q

eval: up
	$(PYTHON) -m tools.experiment eval --config $(CONFIG) --restart-compose --repeats $(REPEATS) --output $(RESULTS)

dev: up
	$(PYTHON) -m tools.experiment eval --split dev --restart-compose --config $(CONFIG) --repeats 1 --output $(RESULTS)

load: up
	$(PYTHON) -m tools.experiment load --config $(CONFIG) --concurrency $(CONCURRENCY) --output $(RESULTS)

release: test
	$(PYTHON) -m tools.experiment gate --config $(CONFIG) --output $(RESULTS)

down:
	$(COMPOSE) --profile local-llm down

clean:
	$(COMPOSE) --profile local-llm down --volumes

local-model: env
	$(COMPOSE) --profile local-llm up -d llm
