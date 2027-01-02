//! The program `rustvello`, started as a user starts it: what it prints and how it
//! ends. One test program for all of it, because each one links every backend.

mod celler;
#[cfg(unix)]
mod celler_auto;
mod general;
