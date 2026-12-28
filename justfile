# Cross-platform shell configuration
# Use PowerShell on Windows (higher precedence than shell setting)
set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]
# Use sh on Unix-like systems
set shell := ["sh", "-c"]

export VIRTUAL_ENV := ".venv"  # this requires a pre-commit


[doc("All command information")]
default:
  @just --list --unsorted --list-heading $'FastStream  commands…\n'


# Infra
[doc("Init infra")]
[group("infra")]
init python="3.11":
  docker build . --build-arg PYTHON_VERSION={{python}}
  uv sync --group dev -p {{python}}

[doc("Fail when uv.lock is out of sync with pyproject.toml")]
[group("infra")]
lock-check:
  uv lock --check

[doc("Run all containers")]
[group("infra")]
up:
  docker compose up -d

[doc("Stop all containers")]
[group("infra")]
stop:
  docker compose stop

[doc("Down all containers")]
[group("infra")]
down:
  docker compose down


[doc("Run fast tests")]
[group("tests")]
test +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "not slow and not connected" -n auto

[doc("Run all tests")]
[group("tests")]
test-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "all" -n auto

[doc("Fail on fixtures no test requests")]
[group("tests")]
unused-fixtures:
  uv run --frozen python -m pytest --collect-only -q -m "" -p tests.unused_fixtures

[doc("Fail on marks that drop a test from the CI job meant to run it")]
[group("tests")]
misplaced-marks:
  uv run --frozen python -m pytest --collect-only -q -m "" -p tests.misplaced_marks

[doc("Run fast tests with coverage")]
[group("tests")]
test-coverage +param="tests/":
  -docker compose exec faststream uv run sh -c "pytest {{param}} -m 'not slow and not connected' -n auto --cov --cov-report=term:skip-covered"

[doc("Run all tests with coverage")]
[group("tests")]
test-coverage-all +param="tests/":
  -docker compose exec faststream uv run sh -c "pytest {{param}} -m 'all' -n auto --cov --cov-report=term:skip-covered"


# CI runs pytest on the runner, using the Python version selected by the job.
[doc("Install test dependencies into the CI runner's system Python")]
[group("ci")]
ci-install:
  uv pip install --system --group optionals --group testing .

_ci-coverage marks:
  pytest --cov --cov-report= -vv -m "{{marks}}"

_ci-smoke broker:
  pytest -n auto -vv -m "{{broker}} and not connected"

[doc("Run all tests without broker connections and collect coverage")]
[group("ci")]
ci-test: (_ci-coverage "not connected")

[doc("Run Kafka tests without a broker")]
[group("ci")]
ci-test-kafka: (_ci-smoke "kafka")

[doc("Run all Kafka tests with coverage")]
[group("ci")]
ci-test-kafka-all: (_ci-coverage "kafka")

[doc("Run Confluent Kafka tests without a broker")]
[group("ci")]
ci-test-confluent: (_ci-smoke "confluent")

[doc("Run all Confluent Kafka tests with coverage")]
[group("ci")]
ci-test-confluent-all: (_ci-coverage "confluent")

[doc("Run RabbitMQ tests without a broker")]
[group("ci")]
ci-test-rabbit: (_ci-smoke "rabbit")

[doc("Run all RabbitMQ tests with coverage")]
[group("ci")]
ci-test-rabbit-all: (_ci-coverage "rabbit")

[doc("Run NATS tests without a broker")]
[group("ci")]
ci-test-nats: (_ci-smoke "nats")

[doc("Run all NATS tests with coverage")]
[group("ci")]
ci-test-nats-all: (_ci-coverage "nats")

[doc("Run MQTT tests without a broker")]
[group("ci")]
ci-test-mqtt: (_ci-smoke "mqtt")

[doc("Run all MQTT tests with coverage")]
[group("ci")]
ci-test-mqtt-all: (_ci-coverage "mqtt")

[doc("Run Redis tests without a broker")]
[group("ci")]
ci-test-redis: (_ci-smoke "redis")

[doc("Run all Redis tests with coverage")]
[group("ci")]
ci-test-redis-all: (_ci-coverage "redis")

[doc("Run Redis Cluster tests without a broker")]
[group("ci")]
ci-test-redis-cluster: (_ci-smoke "redis_cluster")

[doc("Run all Redis Cluster tests with coverage")]
[group("ci")]
ci-test-redis-cluster-all: (_ci-coverage "redis_cluster")

[doc("Run Redis Sentinel tests without a broker")]
[group("ci")]
ci-test-redis-sentinel: (_ci-smoke "redis_sentinel")

[doc("Run all Redis Sentinel tests with coverage")]
[group("ci")]
ci-test-redis-sentinel-all: (_ci-coverage "redis_sentinel")


# Docs
_docs *params:
  cd docs && uv run --frozen python docs.py {{params}}

[doc("Build docs")]
[group("docs")]
docs-build:
  just _docs build

[doc("Build the guides strictly and check the built site, as CI does")]
[group("docs")]
docs-check:
  just _docs check

[doc("Build API Reference")]
[group("docs")]
docs-build-api:
  just _docs build-api-docs

[doc("Update release notes")]
[group("docs")]
docs-update-release-notes:
  just _docs update-release-notes

[doc("Serve docs")]
[group("docs")]
docs-serve params="":
  just _docs live 8000 {{params}}


# Linter
_linter *params:
  uv run --no-dev --group lint --frozen {{params}}

[doc("Ruff format")]
[group("linter")]
ruff-format *params:
  just _linter ruff format {{params}}

[doc("Ruff check")]
[group("linter")]
ruff-check *params:
  just _linter ruff check --exit-non-zero-on-fix {{params}}

_codespell:
  just _linter codespell -L Dependant,dependant --skip "./docs/site"

[doc("Check typos")]
[group("linter")]
typos: _codespell
  just _linter pre-commit run --all-files typos

alias lint := linter

[doc("Linter run")]
[group("linter")]
linter: ruff-format ruff-check _codespell


# Static analysis
_static *params:
  uv run --frozen {{params}}

[doc("Mypy check")]
[group("static analysis")]
mypy *params:
  just _static mypy {{params}}

[doc("Pyright check")]
[group("static analysis")]
pyright *params:
  just _static pyright {{params}}

[doc("Pyrefly check")]
[group("static analysis")]
pyrefly *params:
  just _static pyrefly check {{params}}

[doc("ty check")]
[group("static analysis")]
ty *params:
  just _static ty check {{params}}

[doc("Bandit check")]
[group("static analysis")]
bandit:
  just _static bandit -c pyproject.toml -r faststream

# Not in the `lint` group: semgrep pins `opentelemetry-sdk~=1.37`, and inside the
# project's resolution that pin held the version FastStream is locked and tested with.
[doc("Semgrep check")]
[group("static analysis")]
semgrep:
  uvx semgrep@1.150.0 scan --config auto --error --skip-unknown-extensions faststream

[doc("Slotscheck check")]
[group("static analysis")]
slotscheck:
  just _static slotscheck -m faststream

[doc("Zizmor check")]
[group("static analysis")]
zizmor:
  just _static zizmor .

[doc("Import contracts check")]
[group("static analysis")]
import-linter:
  just _static lint-imports

[doc("Actionlint check")]
[group("static analysis")]
actionlint:
  just _static actionlint

[doc("Static analysis check")]
[group("static analysis")]
static-analysis: mypy pyright pyrefly ty bandit semgrep import-linter slotscheck


# Pre-commit
_pre_commit *params:
  uv run --frozen pre-commit {{params}}

[doc("Install pre-commit hooks")]
[group("pre-commit")]
pre-commit-install:
  just _pre_commit install

[doc("Pre-commit modified files")]
[group("pre-commit")]
pre-commit:
  just _pre_commit run

[doc("Pre-commit all files")]
[group("pre-commit")]
pre-commit-all *args:
  just _pre_commit run --all-files {{args}}


# Kafka
[doc("Run kafka container")]
[group("kafka")]
kafka-up:
  docker compose up -d kafka

[doc("Stop kafka container")]
[group("kafka")]
kafka-stop:
  docker compose stop kafka

[doc("Show kafka logs")]
[group("kafka")]
kafka-logs:
  docker compose logs -f kafka

[doc("Run kafka memory tests")]
[group("kafka")]
[group("tests")]
test-kafka +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "kafka and not connected and not slow" -n auto

[doc("Run kafka all tests")]
[group("kafka")]
[group("tests")]
test-kafka-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "kafka or (kafka and slow)" -n auto

[doc("Run confluent memory tests")]
[group("kafka")]
[group("tests")]
test-confluent +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "confluent and not connected and not slow" -n auto

[doc("Run confluent all tests")]
[group("confluent")]
[group("tests")]
test-confluent-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "confluent or (confluent and slow)" -n auto


# RabbitMQ
[doc("Run rabbitmq container")]
[group("rabbitmq")]
rabbit-up:
  docker compose up -d rabbitmq

[doc("Stop rabbitmq container")]
[group("rabbitmq")]
rabbit-stop:
  docker compose stop rabbitmq

[doc("Show rabbitmq logs")]
[group("rabbitmq")]
rabbit-logs:
  docker compose logs -f rabbitmq

[doc("Run rabbitmq memory tests")]
[group("rabbitmq")]
[group("tests")]
test-rabbit +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "rabbit and not connected and not slow" -n auto

[doc("Run rabbitmq all tests")]
[group("rabbitmq")]
[group("tests")]
test-rabbit-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "rabbit or (rabbit and slow)" -n auto


# Redis
[doc("Run redis container")]
[group("redis")]
redis-up:
  docker compose up -d redis

[doc("Stop redis container")]
[group("redis")]
redis-stop:
  docker compose stop redis

[doc("Show redis logs")]
[group("redis")]
redis-logs:
  docker compose logs -f redis

[doc("Run redis memory tests")]
[group("redis")]
[group("tests")]
test-redis +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "redis and not connected and not slow" -n auto

[doc("Run redis all tests")]
[group("redis")]
[group("tests")]
test-redis-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "redis or (redis and slow)" -n auto


# Redis Cluster
[doc("Run redis-cluster container")]
[group("redis-cluster")]
redis-cluster-up:
  docker compose up -d --wait --wait-timeout 30 redis-cluster

[doc("Stop redis-cluster container")]
[group("redis-cluster")]
redis-cluster-stop:
  docker compose stop redis-cluster

[doc("Show redis-cluster logs")]
[group("redis-cluster")]
redis-cluster-logs:
  docker compose logs -f redis-cluster

[doc("Run redis-cluster fast tests")]
[group("redis-cluster")]
[group("tests")]
test-redis-cluster +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "redis_cluster and not connected and not slow" -n auto

[doc("Run redis-cluster all tests")]
[group("redis-cluster")]
[group("tests")]
test-redis-cluster-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "redis_cluster or (redis_cluster and slow)" -n auto

# Redis Sentinel
[doc("Run redis-sentinel container")]
[group("redis-sentinel")]
redis-sentinel-up:
  docker compose up -d --wait --wait-timeout 30 redis-sentinel

[doc("Stop redis-sentinel container")]
[group("redis-sentinel")]
redis-sentinel-stop:
  docker compose stop redis-sentinel

[doc("Show redis-sentinel logs")]
[group("redis-sentinel")]
redis-sentinel-logs:
  docker compose logs -f redis-sentinel

[doc("Run redis-sentinel fast tests")]
[group("redis-sentinel")]
[group("tests")]
test-redis-sentinel +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "redis_sentinel and not connected and not slow" -n auto

[doc("Run redis-sentinel all tests")]
[group("redis-sentinel")]
[group("tests")]
test-redis-sentinel-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "redis_sentinel" -n auto


# Nats
[doc("Run nats container")]
[group("nats")]
nats-up:
  docker compose up -d nats

[doc("Stop nats container")]
[group("nats")]
nats-stop:
  docker compose stop nats

[doc("Show nats logs")]
[group("nats")]
nats-logs:
  docker compose logs -f nats

[doc("Run nats memory tests")]
[group("nats")]
[group("tests")]
test-nats +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "nats and not connected and not slow" -n auto

[doc("Run nats all tests")]
[group("nats")]
[group("tests")]
test-nats-all +param="tests/":
  docker compose exec faststream uv run pytest {{param}} -m "nats or (nats and slow)" -n auto

[doc("Run benchmarks")]
[group("benchmarks")]
bench:
  uv run --frozen python benchmarks/bench.py

[doc("Run the CodSpeed benchmarks")]
[group("benchmarks")]
bench-codspeed:
  uv run --frozen pytest benchmarks/ --codspeed
