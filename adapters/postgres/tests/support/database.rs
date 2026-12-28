//! The live database, or permission to skip without one.

use mnesis_store_testing::{Gate, env_gate};

/// `None` lets a local run skip. With `MNESIS_REQUIRE_DATABASE` set, as in CI,
/// a missing `DATABASE_URL` panics instead.
pub fn url() -> Option<String> {
    match env_gate("DATABASE_URL", "MNESIS_REQUIRE_DATABASE") {
        Gate::Run => std::env::var("DATABASE_URL").ok(),
        Gate::Skip => None,
    }
}
