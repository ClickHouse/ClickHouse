// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! What `#[ephyra::test(search = ...)]` does with the value its search
//! returns. The macro's expansion calls [`drive`], and turns the value into
//! the error `drive` takes with [`SearchResult`]; nothing else should use
//! this module.

use std::fmt::Debug;

use crate::{
    Config,
    Gen,
    Report,
    Run,
    Testable,
};

/// Run `search` over a fresh run, as `#[ephyra::test(search = ...)]` does:
/// replay the remembered inputs, and unless one failed call `search`, which
/// drives the run and returns the error it ended with, if any. An error
/// turns an otherwise passing run into `Aborted`; a failure keeps its
/// verdict.
pub fn drive<G, R, P>(
    config: &Config,
    generator: G,
    property: P,
    search: impl FnOnce(&mut Run<G, P>) -> Option<String>,
) -> Report
where
    G: Gen,
    G::Value: Clone + Debug,
    R: Testable,
    P: FnMut(G::Value) -> R,
{
    let mut run = Run::new(config, generator, property);
    let error = if run.remembered() { None } else { search(&mut run) };
    run.finish_search(error)
}

/// The search's return value. Starting at `&&&Returned(value)`, method
/// lookup drops one reference at a time until an implementation applies.
pub struct Returned<O>(pub O);

/// Recognize a `Result` without requiring other return types to opt in.
pub trait SearchResult {
    /// The message of an `Err`, with details when the error implements `Debug`.
    fn __ephyra_search_error(&self) -> Option<String>;
}

impl<T, E: Debug> SearchResult for &&Returned<Result<T, E>> {
    fn __ephyra_search_error(&self) -> Option<String> {
        self.0.as_ref().err().map(|error| format!("the search returned an error: {error:?}"))
    }
}

impl<T, E> SearchResult for &Returned<Result<T, E>> {
    fn __ephyra_search_error(&self) -> Option<String> {
        self.0.is_err().then(|| "the search returned an error".to_string())
    }
}

impl<O> SearchResult for Returned<O> {
    fn __ephyra_search_error(&self) -> Option<String> {
        None
    }
}
