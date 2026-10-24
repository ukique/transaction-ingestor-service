# Docs

## `amount` in the Transaction table / struct

`amount` is stored as a whole number (`BIGINT` in the database, `int64` in Go) in the
**smallest unit of the currency**. Never store decimals or floats.

| Currency | Smallest unit | Stored value for 10.50 | Conversion when saving |
|----------|---------------|------------------------|------------------------|
| USD      | cent          | `1050`                 | amount × 100           |
| EUR      | cent          | `1050`                 | amount × 100           |
| GBP      | penny         | `1050`                 | amount × 100           |
| JPY      | yen (no minor unit) | `1000` for ¥1000 | no conversion          |

### Rules

- Convert **only at the system edges**: decimal string to integer on input, integer to decimal string on output.
- When displaying, divide by 100 (USD, EUR, GBP) or show as is (JPY).
- Inside the code and database, `amount` is always a whole number.
- `amount` must be greater than 0.


## Kafka unavailable Error because of Flush

### Run integration test only with timeout

```bash
go test -run TestIntegration -count=1 -v ./internal/testutil
```

## Run Tests

### Run BenchmarkSaveTransaction Test
```bash
go test -bench=BenchmarkSaveTransaction -benchtime=5000x -benchmem -run='^$' ./internal/testutil
```

### Run BenchmarkTransactionConsumer Test
```bash
go test -bench=BenchmarkTransactionConsumer -benchtime=2000x -benchmem -run='^$' ./internal/testutil
```

## Run a LocalStack

```bash
docker compose -f docker-compose-aws.yml up localstack
```

## Run a Terraform

```bash
docker compose -f docker-compose-aws.yml run --rm terraform init
```

