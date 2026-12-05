//! Generates Rust types, the gRPC client and the gRPC server trait from
//! `proto/tinyredis/v1/kv.proto`, and writes a file descriptor set that the
//! server exposes through gRPC reflection.

use std::{env, error::Error, path::PathBuf};

const PROTO_ROOT: &str = "proto";
const PROTOS: &[&str] = &["proto/tinyredis/v1/kv.proto"];

fn main() -> Result<(), Box<dyn Error>> {
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);

    // Rebuild whenever anything under proto/ changes (new files included).
    println!("cargo:rerun-if-changed={PROTO_ROOT}");

    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("tinyredis_descriptor.bin"))
        .compile_protos(PROTOS, &[PROTO_ROOT])?;

    Ok(())
}
