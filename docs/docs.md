# Docs

<a id="description"></a>
## _Description_
[description-link]: #description

### [- Better to know][better-link]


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


## Better to know
[better-link]: #better-to-know

#### Jump Back
- [Get Back to Description][description-link]

### Message Reordering & Race Conditions

#### According to the future features (adding related transactions)

**_The Problem_**: If Transaction A for User 1 fails and goes to transactions-retry, while Transaction B for User 1 succeeds immediately after, Transaction B will update the database before Transaction A does. When Transaction A finally retries and succeeds, older data overwrites newer data, corrupting the user's state.

### If OFFSET will be a bottleneck
Current architecture uses sequential processing per partition to maintain safe offset tracking and ordering. If throughput becomes a bottleneck in the future, scaling will be achieved by increasing partition count and running additional consumer instances, rather than introducing internal worker pools, to preserve clean offset commit semantics."

## AWS

AWS Secrets Manager: GetSecretValue, https response error StatusCode: 400 

how to fix: 

```bash
docker compose -f docker-compose-aws.yml run --rm terraform apply -replace="aws_secretsmanager_secret.kafka" -replace="aws_secretsmanager_secret_version.kafka" -replace="aws_secretsmanager_secret.db" -replace="aws_secretsmanager_secret_version.db"
```