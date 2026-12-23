//! DSH-517 quarantine replay, the Rust twin of the Spring `quarantine-replay` profile (`QuarantineReplayer`, BUF-303).
//!
//! 1. The end offsets of the quarantine topic are fixed at start; records quarantined later wait for the next run.
//! 2. Reading starts at the replay group's commit (everything before it was already replayed).
//! 3. One source (main topic, partition, offset) is sent once: copies from quarantine write retries are skipped.
//! 4. Key and value go back to the main topic byte for byte; `oht.q.replays` is incremented.
//! 5. A poll is committed only after every record sent from it is ACKed; a crash re-sends (the store folds it).
//!
//! The output is counts only, never record content. Do not run two at once.

pub mod config;
pub mod java;
pub mod kafka;
pub mod select;
