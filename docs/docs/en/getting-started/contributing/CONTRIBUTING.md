---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 3
---

# Development

Before contributing, read the [AI Policy](ai-policy.md){.internal-link}.
It covers AI assistance and automated contribution farms. Contributors without write access may have
one open PR, including drafts, until their first PR is merged into FastStream.

After cloning the project, you'll need to set up the development environment. Here are the guidelines on how to do this.

## Install Justfile Utility

Install justfile on your system:

https://just.systems/man/en/prerequisites.html

View all available commands:

```bash
just
```

## Install uv

Install uv on your system:

https://docs.astral.sh/uv/getting-started/installation/

## Init development environment

Build faststream image and install all dependencies:

```bash
just init
```

By default, this builds Python 3.11. If you need another version, pass it as an argument to the just command:

```bash
just init 3.11.5
```

To check available Python versions, refer to the pyproject.toml file in the project root.

## Run all Dependencies

Start all dependencies as docker containers:

```bash
just up
```

Once you are done with development and running tests, you can stop the dependencies' docker containers by running:

```bash
just stop
# or
just down
```

## Running Tests

To run fast tests, use:

```bash
just test
```

To run all tests with brokers connections, use:

```bash
just test-all
```

To run tests with coverage:

```bash
just test-coverage
# or
just test-coverage-all
```

To run tests in a specific directory, pass its path to the recipe.

```bash
just test tests/brokers/kafka
# or
just test-all tests/brokers/kafka
# or
just test-coverage tests/brokers/kafka
```

You can add pytest flags such as `-vv` and `-s`.

```bash
just test -vv
# or
just test tests/brokers/kafka -vv
# or
just test -vv -s
```

### Redis Sentinel tests

Run the fast Sentinel tests in the `faststream` development container.
If you already ran `just up`, you can skip the first command.

```bash
docker compose up -d faststream
just test-redis-sentinel
```

For the full suite, including slow and connected tests, start the Sentinel service
and wait for its health check.

```bash
just redis-sentinel-up
just test-redis-sentinel-all
```

The service uses host networking and needs ports `26379` (Sentinel) and `6380`–`6382`
(Redis) free on the host. The `faststream` group has a fixed master on port `6380`.
The failover tests switch the master of a separate group, `faststream-failover`,
between ports `6381` and `6382`. Run only one failover suite per service at a time.

Use `just redis-sentinel-logs` to inspect the service and `just redis-sentinel-stop` to stop it.

### Running the CI tests locally

The `ci-test` recipes run pytest in the current Python environment. After `just init`,
activate `.venv` so that `pytest` is on your path. CI uses `just ci-install` to install
dependencies into the runner's system Python.

| Command | Tests |
| --- | --- |
| `just ci-test` | All tests without broker connections, with coverage |
| `just ci-test-kafka` | Kafka tests without broker connections, in parallel |
| `just ci-test-kafka-all` | All Kafka tests, including connected tests, with coverage |

These commands include slow tests. Start Kafka with `just kafka-up` before running
`just ci-test-kafka-all`. For other brokers, replace `kafka` in the test command with
`confluent`, `rabbit`, `nats`, `mqtt`, `redis`, `redis-cluster` or `redis-sentinel`.
For example, `just ci-test-redis-sentinel` runs without a broker. For
`just ci-test-redis-sentinel-all`, start the service with `just redis-sentinel-up`.

## Pytest Marks Usage Rules

### Broker-specific marks

Use the mark that matches the broker or client under test.

| Broker or client | Pytest mark |
| --- | --- |
| Kafka with aiokafka | `kafka` |
| Kafka with confluent-kafka | `confluent` |
| RabbitMQ | `rabbit` |
| NATS | `nats` |
| MQTT | `mqtt` |
| Standalone Redis | `redis` |
| Redis Cluster | `redis_cluster` |
| Redis Sentinel | `redis_sentinel` |

Under `tests/brokers/redis/`, put shared test cases in `base/`. Inherit them in
`standalone/`, `cluster/` and `sentinel/` with the corresponding broker configuration
and mark. Keep tests specific to one connection mode in its own directory.

Add `connected` when a test requires a real broker connection.
For example, this test requires RabbitMQ.

```python
@pytest.mark.asyncio()
@pytest.mark.connected()
@pytest.mark.rabbit()
async def test_rabbit_connection():
    pass
```

### Other marks

- Mark slow-running tests with `slow`. `just test` skips them. The CI recipes include them.
- The test suite automatically adds `all` to every test for `just test-all`.

### Skip marks

Import from `tests/marks.py` and apply to individual tests or classes to skip under certain conditions:

- `@skip_windows`: Skips tests on Windows OS.
- `@skip_macos`: Skips tests on macOS.
- `@pydantic_v1`: Runs only if Pydantic v1 is installed (skips on v2).
- `@pydantic_v2`: Runs only if Pydantic v2 is installed (skips on v1).
- `@require_confluent`: Skips if `confluent-kafka` is not installed.
- `@require_aiokafka`: Skips if `aiokafka` is not installed (for standard Kafka).
- `@require_aiopika`: Skips if `aio-pika` is not installed (RabbitMQ).
- `@require_redis`: Skips if `redis` is not installed.
- `@require_nats`: Skips if `nats-py` is not installed.

When writing new tests, always mark them appropriately with broker-specific marks if they require external services, and use skip marks for conditional execution.

By default, `just test` excludes tests marked `slow` or `connected`. Use `just test-all` to run all tests.

For a custom marker expression, run pytest directly.
This example runs fast tests and skips those marked `kafka` or `rabbit`.

```bash
uv run pytest -m "not slow and not connected and not kafka and not rabbit" -vv
```

## Linter

Run all linters:

```bash
just linter
```
This command run ruff check, ruff format.

To use specific command
```bash
just ruff-check
# or
just ruff-format
```

## Static analysis

To run mypy, please use the following command.

```bash
just mypy
```

## Pre-commit

Run pre-commit:

```bash
just pre-commit
# or
just pre-commit-all
```

## Documentation

For detailed instructions on building and serving the documentation, please refer to the [documentation contribution guide](./docs.md){.internal-link}.

## Opening a pull request

* **One pull request, one change.** Unrelated fixes — a typo you spotted, a lint failure in another module,
  a dependency bump — belong in their own pull request. They are welcome; they just do not travel with a
  feature. An unrelated change makes the diff harder to review and ties a trivial fix to a long discussion.
* **`uv.lock` follows `pyproject.toml`.** A pull request that changes dependencies runs `uv lock` and commits
  the result; CI fails on a lock that is out of sync. A pull request that does not touch dependencies
  leaves `uv.lock` alone.
* **The CLA is signed before review starts.** We do not spend a review round on a contribution we cannot merge.
* **Discussion happens in the pull request, not in a private message.** A decision made in a chat is invisible
  to the next contributor who hits the same question — and to us, six months later.
* A design question with no consequence for the merge does not block it. If it can be answered afterwards,
  we merge and answer afterwards.

## When a maintainer edits your branch

Maintainers sometimes push directly to a pull request branch instead of asking for another round.
When that happens you are owed two things:

* a comment listing **what** was changed and which parts were the maintainer's own preference rather than a project requirement;
* a warning **before** any force-push, so your local branch does not diverge silently.

A maintainer changing behaviour in your branch follows the same rules as you do: the change is explained
in the pull request and comes with a test. A silent behaviour change relies on one person noticing it,
which is not something the project can repeat.

If a change was made on top of your work without an explanation, ask — the explanation is the part that
makes the next contribution easier, and it is our job to provide it.

## Commits

Please, use [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) to name your commits and PR's.

* **build**: Changes that affect the build system or external dependencies (example scopes: gulp, broccoli, npm)
* **ci**: Changes to our CI configuration files and scripts (example scopes: Travis, Circle, BrowserStack, SauceLabs)
* **docs**: Documentation only changes
* **feat**: A new feature
* **fix**: A bug fix
* **perf**: A code change that improves performance
* **refactor**: A code change that neither fixes a bug nor adds a feature
* **style**: Changes that do not affect the meaning of the code (white-space, formatting, missing semi-colons, etc)
* **test**: Adding missing tests or correcting existing tests
* **chore** Miscellaneous commits e.g. modifying .gitignore, ...
