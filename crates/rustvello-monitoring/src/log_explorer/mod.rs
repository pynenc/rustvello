//! Reads pasted log lines and links them to what the monitor knows.
//!
//! [`parser`] takes a line apart, [`refs`] finds the ids in its message, [`resolve`]
//! looks every id up once, [`analysis`] puts the page together and [`picture`] draws
//! the runs that the lines name.

pub mod analysis;
mod json;
pub mod parser;
pub mod picture;
pub mod refs;
pub mod render;
pub mod resolve;
#[cfg(test)]
mod tests;
