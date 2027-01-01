//! What a user of the crate sees: the compiler refuses each file of `compile_fail`,
//! with this text at this place.
//!
//! The unit tests of this crate check the texts on every run, on the same files.

#[test]
#[ignore = "compiles rustvello again, about a minute; run it when the macros or the compiler change"]
fn the_compiler_points_at_each_mistake() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile_fail/*.rs");
}
