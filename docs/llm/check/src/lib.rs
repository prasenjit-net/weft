//! Compiles the code blocks in `docs/llm/*.md` as doctests, and runs the ones
//! not marked `no_run`, so the guides for AI coding agents stay in step with
//! the crates. `cargo test -p weftmux-docs-check` runs just these.
//!
//! Blocks marked `rust,ignore` (signature listings) are skipped. Every other
//! `rust` block must compile against the current API.

#[cfg(doctest)]
#[doc = include_str!("../../recipes.md")]
struct Recipes;

#[cfg(doctest)]
#[doc = include_str!("../../concepts.md")]
struct Concepts;

#[cfg(doctest)]
#[doc = include_str!("../../core.md")]
struct Core;

#[cfg(doctest)]
#[doc = include_str!("../../hyper.md")]
struct Hyper;

#[cfg(doctest)]
#[doc = include_str!("../../cluster.md")]
struct Cluster;

#[cfg(doctest)]
#[doc = include_str!("../../pitfalls.md")]
struct Pitfalls;
