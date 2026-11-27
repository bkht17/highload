PYTHON := .venv/bin/python
PROTO := proto/leaderboard/v1/leaderboard.proto
BENCH_REDIS_PORT := 6390
REDIS_URL ?= redis://localhost:$(BENCH_REDIS_PORT)/0
# The PostgreSQL stack of docker-compose.yml: PgBouncer on 6442 in front of both servers,
# the primary directly on 5442 (migrations, integration tests, benchmark set-up).
DATABASE_URL ?= postgresql://leaderboard:leaderboard@localhost:6442/leaderboard
DATABASE_REPLICA_URL ?= postgresql://leaderboard:leaderboard@localhost:6442/leaderboard_replica
PRIMARY_URL := postgresql://leaderboard:leaderboard@localhost:5442/leaderboard
DB_ENV := DATABASE_URL=$(DATABASE_URL) DATABASE_REPLICA_URL=$(DATABASE_REPLICA_URL)

.PHONY: install proto lint format test test-pg up down db-up migrate bench-redis serve-grpc serve-rest bench bench-native bench-db

install:
	python3 -m venv .venv
	.venv/bin/pip install -e ".[dev]"

proto:
	$(PYTHON) -m grpc_tools.protoc -Iproto --python_out=src --grpc_python_out=src --pyi_out=src $(PROTO)

lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

format:
	.venv/bin/ruff format .
	.venv/bin/ruff check --fix .

test:
	$(PYTHON) -m pytest

# The SQL against a real PostgreSQL; needs `make db-up`.
test-pg:
	TEST_DATABASE_URL=$(PRIMARY_URL) $(PYTHON) -m pytest tests/test_postgres.py

up:
	docker compose up --build -d

down:
	docker compose down

# Only the PostgreSQL part: primary, streaming replica, PgBouncer, schema.
db-up:
	docker compose up -d --build postgres-primary postgres-replica pgbouncer migrate

migrate:
	psql $(PRIMARY_URL) --set ON_ERROR_STOP=1 --file db/schema.sql

# The measurement setup, each in its own terminal. Docker Desktop on macOS adds a VM network hop,
# so the servers run natively. Redis runs without RDB/AOF: snapshot forks would land in the p99
# of whichever protocol happened to be measured at that moment.
bench-redis:
	redis-server --port $(BENCH_REDIS_PORT) --save "" --appendonly no

serve-grpc:
	REDIS_URL=$(REDIS_URL) $(DB_ENV) .venv/bin/leaderboard-grpc

serve-rest:
	REDIS_URL=$(REDIS_URL) $(DB_ENV) .venv/bin/leaderboard-rest

bench:
	$(PYTHON) bench/run_benchmark.py

bench-native:
	$(PYTHON) bench/run_native.py

# SIS #3: the database before and after each tuning step; needs `make db-up`.
bench-db:
	$(PYTHON) bench/run_db_benchmark.py
