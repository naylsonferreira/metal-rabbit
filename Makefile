.PHONY: help install dev test test-cov test-e2e lint format fix build publish clean verify coverage-gate duplication quality

help:
	@echo "Metal-Rabbit - Available Commands:"
	@echo ""
	@echo "  make install       - Install dependencies with Poetry"
	@echo "  make dev           - Install with dev dependencies"
	@echo "  make test          - Run tests with pytest"
	@echo "  make test-cov      - Run tests with coverage report"
	@echo "  make test-e2e      - Run e2e tests (requires RabbitMQ via docker-compose)"
	@echo "  make coverage-gate - Run unit tests and fail under 98% coverage"
	@echo "  make duplication   - Report duplicated code with symilar (report only)"
	@echo "  make quality       - Write the coverage and duplication report"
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
	poetry run pytest -v tests/ -m "not e2e"

test-cov:
	poetry run pytest -v tests/ -m "not e2e" --cov=src/metal_rabbit --cov-report=html --cov-report=term-missing

test-e2e:
	RABBITMQ_HOST=localhost RABBITMQ_USER=guest RABBITMQ_PASSWORD=guest \
		poetry run pytest -v tests/e2e/ -m e2e

coverage-gate:
	@poetry run pytest -q -m "not e2e" --cov-report=xml:coverage.xml --cov-fail-under=98

duplication:
	@mkdir -p .quality
	@poetry run symilar --ignore-imports $$(find src -name '*.py' | sort) > .quality/symilar.txt
	@grep '^TOTAL' .quality/symilar.txt

quality: duplication
	@poetry run python scripts/quality_report.py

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

run-example:
	poetry run python example/main.py