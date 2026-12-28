//! Decide whether a suite that needs an external service may skip.

/// Whether an environment-gated suite may skip.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    /// The environment is present: run.
    Run,
    /// The environment is absent and skipping is allowed here: return.
    Skip,
}

/// `DATABASE_URL`-style gate. When `require_var` is set in the environment
/// (CI sets it), a missing `var` panics with a message that names both, so a
/// job that lost its service cannot report the suite as passed.
#[must_use]
pub fn env_gate(var: &str, require_var: &str) -> Gate {
    if std::env::var_os(var).is_some() {
        return Gate::Run;
    }
    assert!(
        std::env::var_os(require_var).is_none(),
        "{var} is not set, and {require_var} forbids skipping the tests that need it"
    );
    Gate::Skip
}

#[cfg(test)]
mod tests {
    use super::{Gate, env_gate};

    // Every test process has PATH; nothing sets the other two.
    const PRESENT: &str = "PATH";
    const ABSENT: &str = "MNESIS_STORE_TESTING_NEVER_SET";
    const NOT_REQUIRED: &str = "MNESIS_STORE_TESTING_NEVER_REQUIRED";

    #[test]
    fn present_environment_runs() {
        assert_eq!(env_gate(PRESENT, NOT_REQUIRED), Gate::Run);
        assert_eq!(env_gate(PRESENT, PRESENT), Gate::Run);
    }

    #[test]
    fn missing_optional_environment_skips() {
        assert_eq!(env_gate(ABSENT, NOT_REQUIRED), Gate::Skip);
    }

    #[test]
    #[should_panic(
        expected = "MNESIS_STORE_TESTING_NEVER_SET is not set, and PATH forbids skipping"
    )]
    fn missing_required_environment_panics() {
        let _ = env_gate(ABSENT, PRESENT);
    }
}
