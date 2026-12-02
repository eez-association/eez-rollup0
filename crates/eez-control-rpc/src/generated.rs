//! Generated streaming prover wire types and tonic client/server adapters.
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/prove.v1.rs"));
}

/// Composer and the sequencer it follows.
pub mod compose {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/compose.v1.rs"));
    }
}
