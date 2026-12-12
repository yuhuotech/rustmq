fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/apache/rocketmq/v2/definition.proto");
    println!("cargo:rerun-if-changed=proto/apache/rocketmq/v2/service.proto");

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/apache/rocketmq/v2/service.proto"], &["proto"])?;

    Ok(())
}
