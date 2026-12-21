# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

Streamlit, PostgreSQL, Kafka, PySpark, Delta Lake, dbt, Airflow, and Docker Compose.

## Users

Payment data engineers who triage reconciliation failures, inspect source receipts, and verify recovery.

## Product purpose

Show which transactions need attention, why each was flagged, and what data supports that conclusion. Synthetic scenarios cover missing settlements, amount mismatches, delayed refunds, schema failures, and duplicate deliveries.

Live inputs include authenticated payment and settlement feeds and a PostgreSQL transactional outbox. Receipt evidence includes feed provenance and reconciliation status history.
