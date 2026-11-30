//! Generated protobuf stubs for the dbns.v1 services (spec §16).
//!
//! Split into a leaf crate so both the server (`ndb-grpc`) and
//! node-to-node clients (`ndb-cluster` remote peers) can use the same
//! generated types without a dependency cycle.

tonic::include_proto!("dbns.v1");
