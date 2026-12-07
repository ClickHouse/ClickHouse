# Agent evaluation analytics reference

This runnable SQL example records model, retrieval, tool and evaluation attempts and produces a deduplicated per-run cost/latency/quality summary. It is a reference workload, not a new ClickHouse engine feature.

## Run against a disposable ClickHouse instance

Create a dedicated empty database, for example `agent_eval_demo`. Then:

```sh
clickhouse-client --database agent_eval_demo --multiquery < utils/agent-evals/schema.sql
clickhouse-client --database agent_eval_demo --multiquery < utils/agent-evals/test.sql
```

Tests insert fixed IDs and must run in an empty database. A throwIf failure is an assertion failure. For a real application query with a tenant predicate and explicit time/result limits, for example:

```sql
SELECT run_id, attempts, failed_attempts, cost_microusd, p95_attempt_latency_ms, mean_eval_score
FROM agent_run_summary
WHERE tenant_id = 'tenant-a'
ORDER BY started_at DESC
LIMIT 20
SETTINGS max_execution_time = 5, max_result_rows = 20;
```

## Event contract

The identity is tenant/run/step/attempt. Delivery retries repeat an identical record and revision; corrections use a strictly increasing revision. Different physical attempts use different attempt IDs, even if they fail. Run start time is immutable across revisions. Never submit conflicting data at the same revision: tie resolution is not deterministic. FINAL resolves versions before aggregation, independently of merge timing. This is not a financial ledger or an exactly-once ingestion guarantee. The 30-day TTL is eventual; query explicit time windows for strict freshness. Exact quantile and FINAL can be expensive; benchmark and select alternative aggregations or precomputed summaries for large workloads.

Keep model prompts, tool arguments, credentials and raw outputs outside this schema. Tenant predicates are not an authorization boundary: configure row policies or separate databases, access controls and read-only users. Use trusted instrumentation for usage/cost; no self-reported metrics are verified automatically. p95 is per-attempt latency, not end-to-end wall-clock time. Mean score is calculated only from successful eval observations. No external model API calls are made.
