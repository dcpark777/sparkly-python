.PHONY: install test test-fast lint format clean build publish

install:
	uv sync
	uv run pre-commit install

test:
	uv run pytest -v --cov=src --cov-report=term-missing

test-fast:
	uv run pytest -v -m "not slow and not integration"

lint:
	uv run ruff check src tests
	uv run mypy src

format:
	uv run ruff format src tests
	uv run ruff check --fix src tests

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type d -name .pytest_cache -exec rm -rf {} +
	rm -rf .coverage htmlcov dist build *.egg-info metastore_db derby.log

build: clean
	uv build --wheel
	@echo "Built: $$(ls dist/*.whl)"

# Usage: make publish S3_BUCKET=s3://your-bucket/wheels
S3_BUCKET ?= s3://your-datalake/wheels
publish: build
	aws s3 cp dist/*.whl $(S3_BUCKET)/
	@echo "Published to $(S3_BUCKET)/"
