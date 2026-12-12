CONFIG ?= baseline
CONCURRENCY ?= 4
COMPOSE = docker compose -f compose.yaml -f compose.local.yaml
.PHONY: up health seed test eval load down clean
up:
	AGENT_CONFIG=$(CONFIG) python tools/start.py --local
health:
	$(COMPOSE) exec -T agent python - < tools/health.py
seed:
	python tools/seed.py
test:
	python -m pytest -q
eval:
	python tools/evaluate.py --config $(CONFIG)
load:
	AGENT_CONFIG=$(CONFIG) $(COMPOSE) up -d --wait --no-deps agent
	python tools/load_test.py --config $(CONFIG) --concurrency $(CONCURRENCY)
down:
	$(COMPOSE) down
clean:
	$(COMPOSE) down --volumes

.PHONY: check
check:
	python tools/release_check.py
