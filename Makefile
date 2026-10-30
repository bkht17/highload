PYTHON := .venv/bin/python
PROTO := proto/leaderboard/v1/leaderboard.proto

.PHONY: install proto lint format test up down bench bench-native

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

up:
	docker compose up --build -d

down:
	docker compose down

bench:
	$(PYTHON) bench/run_benchmark.py

bench-native:
	$(PYTHON) bench/run_native.py
