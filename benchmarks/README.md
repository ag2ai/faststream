## Run locally

Run the RabbitMQ benchmark from the repository root. It takes ten minutes and
appends the result to `benchmarks/benches.csv`.

```bash
just rabbit-up
just bench
```

To run the CodSpeed suite, start Kafka, RabbitMQ, NATS and Redis first.

```bash
just kafka-up rabbit-up nats-up redis-up
just bench-codspeed
```

## Run with Docker resource limits

With RabbitMQ running, run this command from the `benchmarks` directory.

```docker
docker run --rm \
  --cpus="0.5" \
  --memory="256m" \
  -v "$PWD":/benchmarks \
  -w /benchmarks \
  --network=host \
  python:3.12-slim \
  /bin/bash -c "
  pip install 'faststream[rabbit,redis,nats,kafka,confluent]==0.6.0rc0' fast-depends psutil pytest && \
  python bench.py"
```
