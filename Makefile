PYTHON ?= python3
.PHONY: check fixtures bench
check:
	$(PYTHON) -m unittest discover -s tests -v
	$(PYTHON) -m compileall -q ipc
fixtures:
	$(PYTHON) tools/make_fixtures.py
bench:
	$(PYTHON) tools/benchmark.py
