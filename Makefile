.PHONY: install-dev lint test check
install-dev:
	python3 -m pip install -r requirements-dev.txt
lint:
	ruff check src tests scripts
	@for f in scripts/gcp/*.sh scripts/vm/*.sh publish_to_github.sh; do bash -n "$$f" || exit 1; done
test:
	pytest
check: lint test
