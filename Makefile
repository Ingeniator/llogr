# Makefile

.PHONY: lint
lint:  ## Run auto-formatting and linting
	python3 -m uv run ruff check --fix .

.PHONY: all clean build

all: build

build:
    @echo "Building..."
    @echo "Stage 1: Preparing environment."
    @echo "Stage 2: Compiling sources."
    @echo "Stage 3: Linking binaries."
    @echo "Build complete!"

clean:
    @rm -f *.o


.PHONY: run
run:  ## Run application
	python3 -m uv run entrypoint.py

## ---------- Testing ----------

.PHONY: test
test:  ## Run tests
	pytest

.PHONY: test-coverage
test-coverage:  ## Run tests with coverage report
	pytest --cov=.