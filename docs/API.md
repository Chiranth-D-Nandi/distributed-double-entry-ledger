# LedgerPulse REST API Reference

Base URL: `http://localhost:8080/api/v1`  
Interactive OpenAPI / Swagger UI: `http://localhost:8080/swagger-ui.html`

All mutating endpoints (`POST /entries`, `POST /entries/{id}/reverse`, `POST /holds`, `POST /holds/{id}/capture`, `POST /holds/{id}/void`) require the `Idempotency-Key` header.
- **Identical retry:** Returns persisted HTTP status and body with `X-Idempotency-Replayed: true`.
- **Payload mismatch:** Same `Idempotency-Key` with a different canonical SHA-256 body returns `409 Conflict` (`IDEMPOTENCY_PAYLOAD_MISMATCH`, RFC-7807 `ProblemDetail`).

---

## Accounts

### Create Account
`POST /api/v1/accounts`

```bash
curl -s -X POST http://localhost:8080/api/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{
    "externalCode": "CUST-001",
    "accountType": "LIABILITY",
    "currency": "USD",
    "allowNegativeBalance": false,
    "isHotAccount": false,
    "shardCount": 0,
    "initialBalanceMinor": 100000
  }'
```

### Get Account (Aggregates Hot-Account Shards Automatically)
`GET /api/v1/accounts/{accountId}`

### Get Account Postings Statement
`GET /api/v1/accounts/{accountId}/postings?limit=50&offset=0`

---

## Journal Entries

### Post Multi-Leg Journal Entry
`POST /api/v1/entries`  
Optional header: `X-Ledger-Strategy: ORDERED_LOCKING | SERIALIZABLE_SSI | SHARDED_MICROBATCH`

```bash
curl -s -X POST http://localhost:8080/api/v1/entries \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-2026-0001" \
  -H "X-Ledger-Strategy: SHARDED_MICROBATCH" \
  -d '{
    "referenceId": "ORDER-991",
    "metadata": {"channel": "checkout"},
    "postings": [
      {"accountId": "<CUSTOMER_UUID>", "currency": "USD", "direction": "DEBIT", "amountMinor": 10000},
      {"accountId": "<MERCHANT_UUID>", "currency": "USD", "direction": "CREDIT", "amountMinor": 9700},
      {"accountId": "<FEE_POOL_UUID>", "currency": "USD", "direction": "CREDIT", "amountMinor": 300}
    ]
  }'
```

### Reverse Journal Entry (Idempotent, Single-Reversal Enforced)
`POST /api/v1/entries/{journalEntryId}/reverse`

```bash
curl -s -X POST http://localhost:8080/api/v1/entries/<ENTRY_UUID>/reverse \
  -H "Idempotency-Key: rev-2026-0001"
```

---

## Two-Phase Authorization Holds

### Reserve Hold
`POST /api/v1/holds`

```bash
curl -s -X POST http://localhost:8080/api/v1/holds \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: hold-0001" \
  -d '{
    "sourceAccountId": "<CUSTOMER_UUID>",
    "destinationAccountId": "<MERCHANT_UUID>",
    "currency": "USD",
    "amountMinor": 5000,
    "ttlSeconds": 900
  }'
```

### Capture Hold (Full or Partial)
`POST /api/v1/holds/{holdId}/capture`

```bash
curl -s -X POST http://localhost:8080/api/v1/holds/<HOLD_UUID>/capture \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: cap-0001" \
  -d '{"amountMinor": 3500}'
```

### Void Hold
`POST /api/v1/holds/{holdId}/void`

```bash
curl -s -X POST http://localhost:8080/api/v1/holds/<HOLD_UUID>/void \
  -H "Idempotency-Key: void-0001"
```

---

## Audit & Concurrency Control

- `POST /api/v1/audit/reconcile` — Runs full SQL invariant audit (zero-sum, raw-posting balance drift, hold drift, orphaned outbox events).
- `POST /api/v1/audit/rollup` — Triggers immediate hot-account shard rollup.
- `GET /api/v1/audit/strategy` / `PUT /api/v1/audit/strategy?strategy=SHARDED_MICROBATCH` — Inspects or switches default concurrency strategy.
