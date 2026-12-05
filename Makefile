PYTHON ?= python3.12
PY := .venv/bin/python
export PYTHONPATH := python
export OPENBLAS_NUM_THREADS := 1
export OMP_NUM_THREADS := 3
export GOMAXPROCS ?= 4
RAW := data/processed/flows_clean_full.parquet
EXAMPLE := results/synthetic

.PHONY: setup test lint bench run-sample reproduce figures clean-data baseline
.PHONY: engine research-setup windows audit experiments
setup:
	$(PYTHON) -m venv .venv
	$(PY) -m pip install ./python
test: go-test
	$(PY) -m pytest -q python/tests
lint: go-lint
	$(PY) -m ruff check python
clean-data:
	$(PY) -m graphstream_research.data.clean
baseline:
	$(PY) -m graphstream_research.models.flow_baseline $(RAW) results/stage1 configs/splits cicids2017
run-sample:
	$(PY) python/tools/make_synthetic.py $(EXAMPLE)/flows_clean.csv
reproduce: parity engine
	$(PY) -m graphstream_research.models.flow_baseline $(EXAMPLE)/flows_clean.csv $(EXAMPLE) $(EXAMPLE)/splits synthetic
	$(PY) python/tools/check_windows.py results/stage3/graphstream
engine:
	mkdir -p results/stage3
	cd go && go build -buildvcs=false -o ../results/stage3/graphstream ./cmd/graphstream
bench: engine
	$(PY) -m graphstream_research.experiments.run bench
figures:
	$(PY) -m graphstream_research.reporting.numbers
research-setup:
	$(PY) -m pip install --index-url https://download.pytorch.org/whl/cpu torch==2.6.0
	$(PY) -m pip install './python[research]'
windows:
	$(PY) -m graphstream_research.windows.dataset $(RAW) configs/splits/within_day_chrono.json data/processed/windows
audit: windows
	$(PY) -m graphstream_research.audit.report
experiments: engine audit
	$(PY) -m graphstream_research.data.clean --keep-duplicates
	$(PY) -m graphstream_research.experiments.run E1 E2 E3 E4 E5 E6 E7
	bash python/tools/verify_engine_measurements.sh

STAGE2 := results/stage2
.PHONY: go-test go-lint parity parity-real parser-memory
go-test:
	cd go && go test -race ./...
go-lint:
	cd go && go vet ./... && golangci-lint run ./...
parity: run-sample
	mkdir -p $(STAGE2)
	cd go && go run ./cmd/graphstream features --input ../$(EXAMPLE)/flows_clean.csv --out ../$(STAGE2)/synthetic_features.csv
	$(PY) -m graphstream_research.windows.reference $(EXAMPLE)/flows_clean.csv $(STAGE2)/synthetic_features.csv
parity-real:
	mkdir -p $(STAGE2)
	cd go && go run ./cmd/graphstream features --input ../data/processed/flows_clean.csv --out ../$(STAGE2)/cicids2017_features.csv
	$(PY) -m graphstream_research.windows.reference data/processed/flows_clean.csv $(STAGE2)/cicids2017_features.csv
parser-memory:
	cd go && for rows in 100000 1000000 5000000; do GOGC=100 GOMAXPROCS=2 GRAPHSTREAM_MEMORY_ROWS=$$rows go test -count=1 -run '^TestParserHeap$$' -v ./internal/parser || exit 1; done
