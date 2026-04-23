// Package main is a thin canal→NATS wire. It reads MySQL binlog via
// go-mysql/canal and publishes one NATS message per row event onto
// cdc.binlog. No transaction grouping, no envelope splitting, embedded
// NATS only. See docs/superpowers/specs/2026-04-23-cdc-thin-wire-design.md
// for the authoritative design and invariants.
package main
