//! Docker test helpers for ensuring proper cleanup

use std::future::Future;

/// Run a test with automatic Docker container cleanup
///
/// This helper ensures all Docker containers created during the test are properly
/// cleaned up, including when the test returns an error.
///
/// # Example
///
/// ```rust
/// use crate::helpers::docker::with_docker_cleanup;
///
/// #[tokio::test]
/// async fn test_something_with_docker() {
///     with_docker_cleanup(async {
///         // Your test code here
///         // Containers will be cleaned up automatically
///     }).await;
/// }
/// ```
/// `cleanup_all_containers` drains the process-global container registry, so
/// this excludes every test holding shadow state, not just the other tests
/// that clean up. Tests using this helper must not take the read guard too.
pub async fn with_docker_cleanup<F: Future>(test: F) -> F::Output {
    let _guard = crate::helpers::shadow_cleanup_guard().await;

    // Run the test
    let outcome = test.await;

    // Clean up all registered containers (both from global registry and RAII)
    if let Err(e) = pgmt::docker::cleanup_all_containers().await {
        eprintln!("Warning: Failed to cleanup Docker containers: {}", e);
    }
    outcome
}
