# Payment Reconciliation

Compare payment and settlement records, flag discrepancies, and trace each finding to the events that produced it.

This project uses synthetic payments. Amounts are integers in minor units, and timestamps are timezone-aware.

The first milestone is a versioned event contract. See [event validation](payment/events.py).
