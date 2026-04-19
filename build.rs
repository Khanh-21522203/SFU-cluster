fn main() -> Result<(), Box<dyn std::error::Error>> {
    // TODO: Uncomment when .proto files are ready
    // tonic_build::configure()
    //     .build_server(true)
    //     .build_client(true)
    //     .compile_protos(
    //         &[
    //             "proto/signaling.proto",
    //             "proto/control.proto",
    //             "proto/state.proto",
    //             "proto/policy.proto",
    //             "proto/admin.proto",
    //         ],
    //         &["proto/"],
    //     )?;
    Ok(())
}
