# How I handled late-arriving data

Each payment or refund has an event-time deadline. Before the deadline, a missing counterpart leaves the transaction pending. After the deadline, the due-index scan opens an exception even if no new event arrives. If a counterpart arrives later, the worker rereads that transaction's canonical events and recomputes its status in the same database transaction. [Worker and deadline processing](../../payment/store.py)

The failure drill sends settlement before capture and checks that the status resolves when capture arrives. It also records a refund and delivers its settlement with an event timestamp exactly 24 hours later. The refund exception opens and resolves, and the history preserves each transition. The test drives a historical clock gap, so it runs without a real 24-hour wait. [Failure drill](../../scripts/failure-drill.sh)
