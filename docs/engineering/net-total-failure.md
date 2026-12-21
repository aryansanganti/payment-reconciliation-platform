# Why the net-total reconciliation algorithm failed

I tested a net-total baseline as a shortcut. A capture of 100 and refund of 20 produce an expected net of 80. A settlement of 90 and refund settlement of 10 also produce a net of 80. The shortcut would mark the transaction matched. Both underlying operations are off by 10 minor units. The regression test reproduces this counterexample. [Net-total regression](../../tests/test_ledger.py)

The current SQL pairs capture with settlement and each refund with its own settlement. It compares amounts and currency within each pair before setting the transaction status. In this example the incident contains both a settlement amount mismatch and a refund amount mismatch. [Reconciliation SQL](../../db/02_reconciliation.sql)
