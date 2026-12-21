# How I reduced processing costs

A full rebuild reevaluates every transaction. The worker already knows which transaction IDs changed when it writes a canonical event. I reused that set in the reconciliation SQL and separately indexed deadline checks. The archive also reserves only the next receipt range and can skip starting Spark when that range is empty. [Ledger write path](../../payment/store.py) · [Archive](../../payment/archive.py)

The benchmark gives the same late refund batch to two strategies on local PostgreSQL 14. Both use the same SQL and seed state. The full rebuild reevaluates every transaction. Incremental processing reevaluates the 50 changed IDs. Each strategy ran five times, alternating order. Each trial rolled back to the same pre-reconciliation state.

| Historical transactions | Full rebuild median | Incremental median | Recompute time reduction |
| ---: | ---: | ---: | ---: |
| 100,000 | 1.300378 s | 1.442 ms | 99.89% |
| 1,000,000 | 22.904897 s | 1.595 ms | 99.99% |

Both runs detected all 1,000 labelled discrepancies with zero false positives. Each run also passed a separate check of 100,000 duplicate deliveries followed by replay of those positions. The financial ledger retained the original counts and sums.

The comparison measures PostgreSQL recomputation at this selectivity. The timer excludes Kafka, historical loading, and commit latency. It gives no dollar-cost or service-throughput estimate. The 10-million-transaction scale is still a target. [Benchmark code](../../payment/benchmark.py) · [100,000-transaction raw timings](../../reports/benchmark.json) · [1-million-transaction raw timings](../../reports/benchmark-million.json)
