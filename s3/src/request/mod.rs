#[cfg(feature = "with-async-std")]
pub mod async_std_backend;
#[cfg(feature = "sync")]
pub mod blocking;
pub mod request_trait;
#[cfg(feature = "with-tokio")]
pub mod tokio_backend;

pub use request_trait::*;

#[cfg(all(
    test,
    any(feature = "sync", feature = "with-tokio", feature = "with-async-std")
))]
mod escaping_tests;
