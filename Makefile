SHELL := /bin/bash
COMPOSE := docker compose
MVN := mvn -B -ntp

.DEFAULT_GOAL := help
.PHONY: help test lint package up down logs demo bench chaos

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-8s %s\n", $$1, $$2}'

test: ## Unit + integration tests, including lint (needs Docker for Testcontainers)
	$(MVN) verify

lint: ## Checkstyle, docker-compose validation, shellcheck if installed
	$(MVN) -q checkstyle:check
	$(COMPOSE) config --quiet
	@if command -v shellcheck >/dev/null; then shellcheck bench/*.sh chaos/*.sh; else echo "shellcheck not installed: skipped"; fi
	@echo "lint ok"

package: ## Build the jar (tests skipped; run make test for those)
	$(MVN) -q -DskipTests package

up: package ## Build the image from the host jar and start the stack; waits until healthy
	DOCKER_TARGET=prebuilt $(COMPOSE) up -d --build --wait
	@echo "API http://localhost:8080  Grafana http://localhost:3000  Prometheus http://localhost:9090  Jaeger http://localhost:16686"

down: ## Stop the stack and delete its data
	$(COMPOSE) down -v

logs: ## Follow app and worker logs
	$(COMPOSE) logs -f app worker

demo: up ## Start the stack and submit a few demo jobs (one fails and retries into dead letter)
	./bench/demo.sh

bench: up ## k6 load test (RATE, DURATION, JOB_MS to tune)
	./bench/run.sh

chaos: up ## Load while SIGKILLing workers; verifies exactly-once completion
	./chaos/run.sh
