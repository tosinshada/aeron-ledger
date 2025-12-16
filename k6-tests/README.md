# K6 Load Testing Suite for Aeron Ledger

Load tests for measuring transaction throughput between two hot accounts.

## Prerequisites

Install k6:
```bash
brew install k6
```

Ensure services are running:
```bash
./gradlew :ledger-cluster:run   # Terminal 1
./gradlew :ledger-gateway:run   # Terminal 2
```

## Running Tests

### Smoke Test (1 VU, 10 seconds)
```bash
k6 run hot-accounts-load-test.js
# or explicitly:
k6 run --env SCENARIO=smoke hot-accounts-load-test.js
```

### Load Test (50 VUs, 1 minute)
```bash
k6 run --env SCENARIO=load hot-accounts-load-test.js
```

### Stress Test (ramp to 100 VUs)
```bash
k6 run --env SCENARIO=stress hot-accounts-load-test.js
```

### Spike Test (sudden 200 VU spike)
```bash
k6 run --env SCENARIO=spike hot-accounts-load-test.js
```

## Configuration

Edit `config.js` to customize:
- `baseUrl`: Gateway URL (default: `http://localhost:8080`)
- `transactionAmount`: Max transfer amount in cents
- `thresholds`: Pass/fail criteria
- `scenarios`: VU counts and durations

## Custom Metrics

| Metric | Description |
|--------|-------------|
| `transactions_posted` | Total successful transactions |
| `transactions_failed` | Total failed transactions |
| `transaction_duration` | Custom timing for transactions |
| `transaction_success_rate` | Percentage of successful transactions |

## Interpreting Results

Key metrics to watch:
- **http_req_duration**: Response times (p50, p95, p99)
- **http_reqs**: Requests per second (throughput)
- **http_req_failed**: Error rate
- **transaction_success_rate**: Custom success rate

## Verify Account Balances

After testing:
```bash
curl http://localhost:8080/api/accounts/hot-account-a-00000000-0000-0000-0000-000000000001
curl http://localhost:8080/api/accounts/hot-account-b-00000000-0000-0000-0000-000000000002
```
