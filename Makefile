# LagScope · private PostgreSQL fixtures and model-free local commands
.DEFAULT_GOAL := help
POETRY_CLI = uv tool run --python 3.12 --from poetry==1.8.5 --with poetry-plugin-export==1.8.0 poetry
export ENABLE_TELEMETRY=false
.PHONY: help setup demo demo-ingest trace audit wheel verify
help:
	@echo 'LagScope | make setup · demo · demo-recovery · lab-recovery · stress-recovery · trace · test · audit · wheel · api · worker · down'

setup:
	@mkdir -p .rca
	@test -x .rca/venv/bin/python || uv venv --python 3.12 .rca/venv
	$(POETRY_CLI) check --lock
	$(POETRY_CLI) export --without-hashes -o .rca/runtime.txt
	uv pip install --python $(PYTHON) -r .rca/runtime.txt -e . -r experiments/requirements-test.txt
	uv pip check --python $(PYTHON)

demo: demo-rca
trace: trace-rca
audit: audit-rca audit-recovery
wheel: wheel-rca
verify: test test-vendor audit
PYTHON ?= .rca/venv/bin/python
export LITELLM_LOCAL_MODEL_COST_MAP=True
RCA_TEST = $(PYTHON) -m pytest -q
.PHONY: replay demo demo-db demo-missing test test-recovery sql-check db-up api worker lab eval stress parse-bench down
demo-ingest: db-up
	$(PYTHON) -m experiments.bench.demo

replay:
	$(PYTHON) -m lagscope replay

demo-missing:
	$(PYTHON) -m lagscope replay --missing

db-up:
	PYTHON="$(PYTHON)" sh experiments/db.sh up

demo-db: db-up
	$(PYTHON) -m lagscope.demo --database

INCIDENT_PORT ?= 8741
api: db-up
	$(PYTHON) -m lagscope serve --port $(INCIDENT_PORT)

worker: db-up
	$(PYTHON) -m lagscope worker --policy tree

test:
	$(RCA_PRIVATE) pytest -q tests

.PHONY: lab-package
lab-package:
	$(PYTHON) -m experiments.bench.pack

.PHONY: audit-results
audit-results:
	$(PYTHON) -m experiments.bench.audit

test-recovery: db-up
	$(RCA_TEST) tests/unit/test_postgres.py

sql-check:
	$(PYTHON) -m experiments.bench.sql_check

.PHONY: lab-compose lab-install
lab:
	RCA_INJECT=1 $(PYTHON) -m experiments.lab.native

lab-install:
	sh experiments/lab/install.sh

lab-compose:
	PYTHON="$(PYTHON)" sh experiments/lab/run.sh

eval:
	$(PYTHON) -m experiments.bench.eval

stress: db-up
	$(PYTHON) -m experiments.bench.db

parse-bench:
	$(PYTHON) -m experiments.bench.parse

down:
	sh experiments/db.sh down

.PHONY: takeover
takeover: db-up
	$(PYTHON) -m experiments.bench.takeover

.PHONY: recorded
recorded: db-up
	$(PYTHON) -m experiments.bench.recorded

.PHONY: eval-policy
eval-policy:
	$(PYTHON) -m experiments.bench.compare

.PHONY: stress-ingest
stress-ingest: db-up
	$(PYTHON) -m experiments.bench.ingest

.PHONY: lab-checkout
lab-checkout: db-up
	$(PYTHON) -m experiments.lab.checkout

.PHONY: audit-policy
audit-policy:
	$(PYTHON) -m experiments.bench.audit_policy

.PHONY: smoke-http
smoke-http: db-up
	$(PYTHON) -m experiments.bench.http_smoke

.PHONY: test-vendor test-integration stress-http
test-integration:
	$(RCA_PRIVATE) pytest -q tests/integration

test-vendor:
	@mkdir -p .rca
	@home=$$(mktemp -d "$(CURDIR)/.rca/vendor.XXXXXX") || exit 1; \
	trap 'rm -rf "$$home"' EXIT; export HOME="$$home"; \
	cd vendor && $(abspath $(PYTHON)) -m pytest -q -c /dev/null --confcutdir=tests -p no:cacheprovider tests/core/test_tool_executor.py tests/core/test_fixed_tool_executor.py tests/config_class/test_alertmanager_source_factory.py tests/test_server_lifespan.py tests/test_server_endpoints.py tests/test_server_executor_cache.py

stress-http: db-up
	$(PYTHON) -m experiments.bench.http_smoke --bursts

.PHONY: demo-wheel
demo-wheel:
	sh experiments/bench/wheel.sh

.PHONY: demo-rca test-rca eval-rca audit-rca lab-rca stress-rca down-rca
RCA_PRIVATE = PYTHON="$(abspath $(PYTHON))" sh experiments/bench/rca/isolated.sh
RCA_NEW = RCA_RUN=$$(date -u +%Y%m%dT%H%M%SZ)-$$$$
demo-rca:
	$(RCA_PRIVATE) experiments.bench.rca.demo

test-rca:
	$(RCA_PRIVATE) pytest --confcutdir=tests -c /dev/null -p no:cacheprovider -q tests/unit/test_diagnosis.py

lab-rca:
	@test "$(RCA_INJECT)" = 1 || { echo 'Set RCA_INJECT=1 for isolated local fault injection'; exit 2; }
	$(RCA_NEW) $(RCA_PRIVATE) experiments.lab.chain --inject --rounds 2

eval-rca:
	$(RCA_NEW) $(PYTHON) -m experiments.bench.rca.evaluate

audit-rca: audit-results audit-policy
	$(PYTHON) -B -m experiments.bench.rca.audit

.PHONY: test-fault
test-fault:
	$(RCA_NEW) $(RCA_PRIVATE) experiments.bench.rca.load fault 2

stress-rca:
	$(RCA_NEW) $(RCA_PRIVATE) experiments.bench.rca.load

down-rca:
	@sh experiments/bench/rca/check-clean.sh

.PHONY: trace-rca
SAMPLE ?= 7a5dfca2
trace-rca:
	$(PYTHON) -m experiments.bench.rca.trace "$(SAMPLE)"

.PHONY: wheel-rca
wheel-rca:
	RCA_WHEEL_FULL=1 sh experiments/bench/wheel.sh

# Compatibility with existing integration jobs.
.PHONY: test-holmes stress-holmes
test-holmes: test-integration test-vendor
stress-holmes: stress-http

.PHONY: lab-recovery demo-recovery stress-recovery audit-recovery
lab-recovery:
	@test "$(RCA_INJECT)" = 1 || { echo 'Set RCA_INJECT=1 for private recovery lab'; exit 2; }
	@export $(RCA_NEW); $(RCA_PRIVATE) experiments.lab.recovery $(RECOVERY_ARGS) && \
        $(PYTHON) -m experiments.bench.recovery check --matrix "$$RCA_RUN"

demo-recovery:
	$(RCA_NEW) $(RCA_PRIVATE) experiments.bench.recovery demo

stress-recovery:
	$(RCA_NEW) $(RCA_PRIVATE) experiments.bench.recovery_load

audit-recovery:
	$(PYTHON) -B -m experiments.bench.recovery audit
