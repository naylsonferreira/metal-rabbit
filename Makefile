.PHONY: help install dev test test-cov lint format fix build publish clean verify

help:
	@echo "Metal-Rabbit - Available Commands:"
	@echo ""
	@echo "  make install       - Install dependencies with Poetry"
	@echo "  make dev           - Install with dev dependencies"
	@echo "  make test          - Run tests with pytest"
	@echo "  make test-cov      - Run tests with coverage report"
	@echo "  make lint          - Run linting with ruff"
	@echo "  make format        - Format code with black and isort"
	@echo "  make fix           - Fix linting errors automatically"
	@echo "  make build         - Build distribution packages"
	@echo "  make publish       - Publish to PyPI (requires auth)"
	@echo "  make clean         - Remove build artifacts and caches"
	@echo "  make verify        - Verify installation works"
	@echo ""

install:
	poetry install

dev:
	poetry install --with dev

test:
	poetry run pytest -v tests/

test-cov:
	poetry run pytest -v tests/ --cov=src/metal_rabbit --cov-report=html --cov-report=term-missing

lint:
	@poetry run hard-lint-py lint src

format:
	@poetry run hard-lint-py format src

fix:
	poetry run ruff check src/ tests/ --fix
	poetry run black src/ tests/
	poetry run isort src/ tests/

build: clean
	poetry build

publish: build
	poetry publish

clean:
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info
	rm -rf .pytest_cache
	rm -rf .ruff_cache
	rm -rf htmlcov/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete

verify:
	poetry run python -c "from metal_rabbit.client import RabbitMQClient; from metal_rabbit.settings import RabbitMQSettings; print('metal-rabbit imported successfully')"
