.PHONY: install-dev lint test check
install-dev:
	python3 -m pip install -e ".[dev]"
lint:
	ruff check src tests scripts
	@for f in scripts/gcp/*.sh scripts/vm/*.sh; do bash -n "$$f" || exit 1; done
test:
	pytest
check: lint test
