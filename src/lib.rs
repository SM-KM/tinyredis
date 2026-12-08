//! tinyredis: a tiny Redis-like key-value store served over gRPC.

/// Code generated from `proto/tinyredis/v1/kv.proto` (package `tinyredis.v1`).
///
/// Contains the message types, the `key_value_client` module with the gRPC
/// client and the `key_value_server` module with the service trait.
pub mod pb {
    tonic::include_proto!("tinyredis.v1");

    /// Encoded file descriptor set for the tinyredis protos, used to serve
    /// gRPC reflection.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("tinyredis_descriptor");
}

pub mod server;
pub mod service;
pub mod store;
