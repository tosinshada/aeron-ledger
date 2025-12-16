# Aeron Ledger

A high-performance banking ledger system using **Aeron Cluster** for replicated state machine and **Aeron Archive** for event sourcing, with a **PostgreSQL** indexer for querying.

## Architecture

```
┌─────────────┐     ┌─────────────────────────────────────────┐
│ REST Gateway│────▶│           Aeron Cluster (Raft)          │
│  (Javalin)  │     │  ┌─────────────────────────────────┐   │
└─────────────┘     │  │  LedgerClusteredService (RSM)    │   │
                    │  │  - Account management            │   │
┌─────────────┐     │  │  - Transaction processing        │   │
│   Client    │────▶│  │  - Double-entry validation       │   │
│    SDK      │     │  └─────────────────────────────────┘   │
└─────────────┘     └────────────────┬────────────────────────┘
                                     │
                                     ▼
                         ┌───────────────────┐
                         │   Aeron Archive   │
                         │   (Event Log)     │
                         └────────┬──────────┘
                                  │
                                  ▼
                         ┌───────────────────┐
                         │  PostgreSQL       │
                         │  Indexer          │
                         └───────────────────┘
```

## Modules

| Module | Description |
|--------|-------------|
| `ledger-common` | SBE schemas, domain models, generated codecs |
| `ledger-cluster` | Aeron Cluster node with LedgerClusteredService |
| `ledger-client` | Java client SDK for cluster operations |
| `ledger-gateway` | REST API gateway (Javalin) |
| `ledger-indexer` | PostgreSQL event projection service |

## Quick Start

### Prerequisites
- Java 21+
- Gradle 8.5+
- PostgreSQL 15+ (for indexer)

### Build
```bash
./gradlew build
```

### Run Cluster Node
```bash
./gradlew :ledger-cluster:run
```

### Run REST Gateway
In a new terminal:
```bash
./gradlew :ledger-gateway:run
```

### Run Indexer
In a new terminal:
```bash
./gradlew :ledger-indexer:run
```

### Test via REST API

**Create Account:**
```bash
curl -X POST http://localhost:8080/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"name": "Cash", "type": "ASSET"}'
```

**Get Account:**
```bash
curl http://localhost:8080/api/accounts/{account-id}
```

**Post Transaction:**
```bash
curl -X POST http://localhost:8080/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "description": "Initial deposit",
    "entries": [
      {"accountId": "CASH_ACCOUNT_ID", "debitAmount": 10000, "creditAmount": 0},
      {"accountId": "EQUITY_ACCOUNT_ID", "debitAmount": 0, "creditAmount": 10000}
    ]
  }'
```

## Domain Model

### Account Types (Double-Entry)
| Type | Normal Balance | Debit Effect | Credit Effect |
|------|----------------|--------------|---------------|
| ASSET | Debit | Increase | Decrease |
| LIABILITY | Credit | Decrease | Increase |
| EQUITY | Credit | Decrease | Increase |
| REVENUE | Credit | Decrease | Increase |
| EXPENSE | Debit | Increase | Decrease |

### Message Types (SBE)
- **Commands:** CreateAccount, PostTransaction, GetAccount
- **Events:** AccountCreated, TransactionPosted, CommandRejected
- **Snapshots:** AccountSnapshotEntry, SnapshotEndMarker

## Configuration

### Cluster Node
- Ingress: `localhost:9010`
- Archive: `/tmp/aeron-ledger/archive`
- Cluster data: `/tmp/aeron-ledger/cluster`

### PostgreSQL Indexer
Environment variables:
- `JDBC_URL`: PostgreSQL connection URL
- `DB_USERNAME`: Database username
- `DB_PASSWORD`: Database password

## License
MIT
