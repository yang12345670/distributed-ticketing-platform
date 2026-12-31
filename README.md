# Distributed Ticketing Platform with Adaptive Admission Control

A system design project for seat selection, reservations, and payments. The design describes a Go backend and a React/TypeScript interface.

## Design

A virtual waiting room would throttle traffic based on latency and queue depth for up to 100,000 concurrent users.

Redis Lua scripts and conditional MySQL updates are proposed to prevent double bookings. A transactional outbox and idempotent Kafka consumers are designed for order recovery.

## Planned test targets

Load tests: 2,000 reservation requests/sec, P95 under 100 ms excluding queue time, and zero overselling.

Fault tests: recovery within 30 seconds with no inventory discrepancies.

## Repository status

This README summarizes the system design from the resume. No source code or test results are included in this repository.
