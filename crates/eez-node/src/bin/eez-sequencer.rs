//! Sequencer node entrypoint: the whole stack, serving `compose.v1` to the
//! composers that follow its chain.

fn main() -> eyre::Result<()> {
    eez_node::run_sequencer()
}
