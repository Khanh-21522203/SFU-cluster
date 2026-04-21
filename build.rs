fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                "proto/raft.proto",
                "proto/sfu_node.proto",
                // Uncomment as other .proto files are added:
                // "proto/signaling.proto",
                // "proto/admin.proto",
            ],
            &["proto/"],
        )?;
    Ok(())
}
