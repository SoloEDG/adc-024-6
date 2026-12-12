PYTHON ?= python3
.PHONY: check fixtures bench bench-zstd
check:
	$(PYTHON) -m unittest discover -s tests -v
	$(PYTHON) -m compileall -q ipc
fixtures:
	$(PYTHON) tools/make_fixtures.py
bench:
	$(PYTHON) tools/benchmark.py
bench-zstd:
	$(PYTHON) tools/bench_zstd.py
