//! The seeds of a test that kills at random.

/// Always the same seed, and one that is new in each run. With a number in the variable
/// `name` only that one, to play a run again; with `new` only a new one.
pub fn seeds(name: &str) -> Vec<u64> {
    let asked = std::env::var(name).unwrap_or_default();
    match asked.trim() {
        "" => vec![1, rand::random()],
        "new" => vec![rand::random()],
        number => vec![number
            .parse()
            .unwrap_or_else(|_| panic!("{name} is a number or `new`, not {number:?}"))],
    }
}

/// Held while a seed is played: when the test fails, it says how to play it again.
pub struct Playing {
    /// The variable of [`seeds`].
    pub name: &'static str,
    pub seed: u64,
}

impl Drop for Playing {
    fn drop(&mut self) {
        if std::thread::panicking() {
            println!("failed; again with {}={}", self.name, self.seed);
        }
    }
}
