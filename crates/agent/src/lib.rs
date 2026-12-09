//! The host agent's building blocks. main.rs wires them together.

pub mod backups;
pub mod cleanup;
pub mod commands;
pub mod fence;
pub mod heartbeat;
pub mod pgconf;
pub mod roles;
pub mod runtime;
pub mod selffence;
pub mod slots;
pub mod status;
pub mod sync;
