//! Policy Executor Binary
//!
//! A separate process implementing the `PolicyService` gRPC interface.
//! Runs alongside the Control Plane binary on the same host.
//!
//! Isolation boundary: policy panics cannot crash the control plane.
//! See `docs/policy/framework.md` for full specification.

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "policy-executor",
    version,
    about = "Policy Executor for SFU Cluster Platform"
)]
struct Cli {
    /// gRPC listen address (loopback or Unix socket)
    #[arg(long, default_value = "127.0.0.1:50051")]
    listen: String,

    /// Path to policy configuration
    #[arg(long, default_value = "config/default.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    tracing::info!(listen = %cli.listen, "Starting Policy Executor");

    // TODO: Load policy configuration from TOML
    // let config = sfu_cluster::config::load(&cli.config)?;

    // TODO: Initialize policy implementations (defaults or custom)
    // let placement       = sfu_cluster::policy::defaults::DefaultPlacementPolicy;
    // let subscription    = sfu_cluster::policy::defaults::DefaultSubscriptionPolicy;
    // let layer_hint      = sfu_cluster::policy::defaults::DefaultLayerHintPolicy;
    // let rebalancing     = sfu_cluster::policy::defaults::DefaultRebalancingPolicy;
    // let cascade_routing = sfu_cluster::policy::defaults::DefaultCascadeRoutingPolicy;
    // let eviction        = sfu_cluster::policy::defaults::DefaultEvictionPolicy;

    // TODO: Build PolicyServiceServer dispatching to trait implementations
    // TODO: Add panic recovery (catch_unwind) per RPC handler
    // TODO: Add structured logging for each call

    // TODO: Start tonic gRPC server
    // tonic::transport::Server::builder()
    //     .add_service(policy_service)
    //     .serve(cli.listen.parse()?)
    //     .await?;

    tracing::info!("Policy Executor listening on {}", cli.listen);
    tokio::signal::ctrl_c().await?;
    tracing::info!("Policy Executor shutting down");

    Ok(())
}
