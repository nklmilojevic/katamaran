pub mod keys;
pub mod term;
pub mod vt;

pub use term::{Cell, GridInfo, MouseOutcome, Scroll, Term, Theme};

#[cfg(test)]
mod tests;
