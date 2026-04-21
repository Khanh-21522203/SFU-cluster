//! SFU Cluster Platform — Library Root
//!
//! Distributed Selective Forwarding Unit cluster for real-time audio/video
//! communication. See `docs/README.md` for full documentation.
//!
//! # Module Organization
//!
//! - [`types`]       — Core domain types, IDs, enums, error types
//! - [`config`]      — TOML configuration parsing
//! - [`metrics`]     — Prometheus metrics and OpenTelemetry tracing
//! - [`state`]       — Cluster State Store (Raft strong tier + Gossip hot tier)
//! - [`forwarding`]  — RTP forwarding engine (data plane hot path)
//! - [`relay`]       — Inter-SFU QUIC relay protocol
//! - [`policy`]      — Policy framework: traits, defaults, gRPC client
//! - [`control`]     — Control plane: Room Manager, Subscription Engine, NHM
//! - [`gateway`]     — Signal Gateway (WebSocket / gRPC signaling)
//! - [`admin`]       — Cluster Admin API (REST / gRPC)

pub mod types;
pub mod config;
pub mod metrics;
pub mod state;
pub mod forwarding;
pub mod relay;
pub mod transport;
pub mod policy;
pub mod control;
pub mod gateway;
pub mod admin;
pub mod rpc;
