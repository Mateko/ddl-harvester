.PHONY: install lint format typecheck test test-databases audit check demo clean

install:
	uv sync --all-groups

lint:
	uv run ruff check src tests
	uv run ruff format --check src tests

format:
	uv run ruff check --fix src tests
	uv run ruff format src tests

typecheck:
	uv run ty check src

test:
	uv run pytest

# Starts a throwaway server of each engine in Docker, crawls it, and stops it again.
test-databases:
	./scripts/test-databases.sh

audit:
	uv run pip-audit

check: lint typecheck test

demo:
	uv run python -m ddl_harvester.demo --output ddl-report

clean:
	rm -rf ddl-report ddl-reports .pytest_cache .ruff_cache .ty_cache .coverage htmlcov dist build
