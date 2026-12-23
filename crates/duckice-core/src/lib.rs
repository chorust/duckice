//! DuckIce reader core.
//!
//! This crate holds the Icechunk session handling, Zarr array validation,
//! coordinate/time-axis checks, block planning and the bounded read pipeline
//! described in `specs/001-read-icechunk/plan.md`.
//!
//! Dependency versions and features are pinned by
//! `specs/001-read-icechunk/research.md`; the local `[patch.crates-io]` entries
//! are documented in `docs/dependency-patches.md`.

pub mod array;
pub mod blocks;
pub mod cache;
pub mod catalog;
pub mod coordinates;
pub mod geometry;
pub mod membership;
pub mod reader;
pub mod request;
pub mod runtime;
pub mod session;
mod statistic;
pub mod tile_cache;
pub mod transport;
pub mod wkb;

// Pinned by T002; `geos` is consumed by the M2 geometry module.
use geos as _;
