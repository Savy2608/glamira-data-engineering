.PHONY: install-dev lint test check
install-dev:
	python3 -m pip install -r requirements-dev.txt
lint:
	ruff check src tests
	bash -n scripts/gcp/*.sh
test:
	pytest
check: lint test
