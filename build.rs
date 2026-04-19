fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile Raft inter-node RPC proto.
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                "proto/raft.proto",
                // Uncomment as other .proto files are added:
                // "proto/signaling.proto",
                // "proto/control.proto",
                // "proto/state.proto",
                // "proto/policy.proto",
                // "proto/admin.proto",
            ],
            &["proto/"],
        )?;
    Ok(())
}
