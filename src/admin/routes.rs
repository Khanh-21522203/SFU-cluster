//! REST endpoints for the Admin API.
//!
//! Endpoints:
//! - GET  /admin/cluster     — cluster state overview
//! - GET  /admin/rooms       — list active rooms
//! - GET  /admin/nodes       — list nodes with capacity
//! - POST /admin/drain/:id   — drain a node (prevent new placements)
//! - POST /admin/rebalance   — trigger manual rebalancing evaluation
//! - GET  /metrics           — Prometheus metrics scrape endpoint

// TODO: Implement using axum or tonic REST
// TODO: Implement authentication (admin API key)
// TODO: Implement /metrics endpoint for Prometheus
