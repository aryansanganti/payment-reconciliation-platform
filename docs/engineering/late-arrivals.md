# How I handled late-arriving data

Each payment or refund has an event-time deadline. Before the deadline, a missing counterpart leaves the transaction pending. After the deadline, the due-index scan opens an exception even if no new event arrives. If a counterpart arrives later, the worker rereads that transaction's canonical events and recomputes its status in the same database transaction. [Worker and deadline processing](../../payment/store.py)

The failure drill sends settlement before capture and checks that the status resolves when capture arrives. It also sends a refund whose event timestamp is 24 hours before its recorded delivery. A separate refund settlement has exactly a 24-hour event-time gap. Both exceptions resolve when the missing event arrives, and the history preserves each transition. The fixture backdates event timestamps to test the clock gap without waiting a day. [Failure drill](../../scripts/failure-drill.sh)
