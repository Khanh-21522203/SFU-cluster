//! SFU Cluster Platform — Main Binary
//!
//! Single binary that supports multiple roles via `--role`:
//! - `gateway`  — Signal Gateway only
//! - `node`     — SFU Node (forwarding engine + relay + heartbeat)
//! - `control`  — Control Plane (Room Manager + SE + NHM + Admin)
//! - `full`     — All roles in one process (development mode)

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "sfu-cluster",
    version,
    about = "Distributed SFU Cluster Platform for real-time audio/video"
)]
struct Cli {
    /// Role to run: gateway, node, control, full
    #[arg(long, default_value = "full")]
    role: String,

    /// Path to configuration file
    #[arg(long, default_value = "config/default.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing subscriber for structured logging.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    tracing::info!(role = %cli.role, config = %cli.config, "Starting SFU Cluster");

    // TODO: Load and validate configuration
    // let config = sfu_cluster::config::load(&cli.config)?;

    // TODO: Initialize metrics registry
    // sfu_cluster::metrics::init(&config.observability)?;

    // TODO: Initialize cluster state store (Raft + Gossip)
    // let state_store = sfu_cluster::state::init(&config.state_store).await?;

    // TODO: Initialize policy client
    // let policy_client = sfu_cluster::policy::client::PolicyClient::new(
    //     &config.policy_executor.endpoint,
    //     config.policy_executor.timeout_ms,
    //     config.policy_executor.fallback,
    // ).await?;

    match cli.role.as_str() {
        "gateway" => {
            tracing::info!("Starting Signal Gateway");
            // TODO: Start Signal Gateway (WebSocket + gRPC signaling server)
            // sfu_cluster::gateway::start(config, state_store).await?;
            tokio::signal::ctrl_c().await?;
        }
        "node" => {
            tracing::info!("Starting SFU Node");
            // TODO: Start SFU Node
            //   - Initialize forwarding engine (SubscriptionTableHandle, SrtpSessionPool, RtpRouter)
            //   - Initialize relay connection manager (quinn endpoint)
            //   - Start heartbeat sender (1 s interval)
            //   - Start gRPC server for SfuNodeControl service
            //   - Bind UDP socket for ICE/DTLS/SRTP
            tokio::signal::ctrl_c().await?;
        }
        "control" => {
            tracing::info!("Starting Control Plane");
            // TODO: Start Control Plane
            //   - Join Raft group
            //   - Start gossip daemon
            //   - Initialize Room Manager
            //   - Initialize Subscription Engine (subscribe to Raft commits)
            //   - Initialize Node Health Monitor
            //   - Start Admin API server
            //   - Start background workers
            tokio::signal::ctrl_c().await?;
        }
        "full" => {
            tracing::info!("Starting Full mode (all roles)");
            // TODO: Start all roles in one process (development mode)
            tokio::signal::ctrl_c().await?;
        }
        _ => {
            anyhow::bail!("Unknown role: {}. Use: gateway, node, control, full", cli.role);
        }
    }

    tracing::info!("Shutting down gracefully");
    Ok(())
}
