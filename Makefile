.DEFAULT_GOAL := help
.PHONY: dev-h2 test-engine build-engine dev-studio build-studio bench docker-up docker-down help

PYTHON ?= python3
BENCH_ARGS ?=
COMPOSE = docker compose --env-file deploy/.env -f deploy/docker-compose.yml

dev-h2: build-engine
	@test -d qyflow-studio/node_modules || npm --prefix qyflow-studio ci
	@java -jar qyflow-engine/target/qyflow-engine.jar --spring.profiles.active=h2 & \
	engine_pid=$$!; \
	trap 'kill "$$engine_pid" 2>/dev/null || true; wait "$$engine_pid" 2>/dev/null || true' EXIT; \
	trap 'exit 130' INT; trap 'exit 143' TERM; \
	npm --prefix qyflow-studio run dev

test-engine:
	mvn -B -f qyflow-engine/pom.xml test

build-engine:
	mvn -B -f qyflow-engine/pom.xml -DskipTests package

dev-studio:
	@test -d qyflow-studio/node_modules || npm --prefix qyflow-studio ci
	npm --prefix qyflow-studio run dev

build-studio:
	npm --prefix qyflow-studio ci
	npm --prefix qyflow-studio run type-check
	npm --prefix qyflow-studio run build

bench: build-engine
	$(PYTHON) qyflow-bench/run_benchmark.py $(BENCH_ARGS)

docker-up:
	$(COMPOSE) up -d --build --wait

docker-down:
	$(COMPOSE) down

help:
	@printf '%s\n' \
	  'dev-h2       Start the H2 engine and Vite Studio' \
	  'test-engine  Run the engine test suite' \
	  'build-engine Package the engine jar' \
	  'dev-studio   Start Vite Studio' \
	  'build-studio Install, type-check and build Studio' \
	  'bench        Build the jar and run the live suite (pass BENCH_ARGS)' \
	  'docker-up    Build and start Compose using deploy/.env' \
	  'docker-down  Stop Compose services'
