use std::time::Duration;

pub trait Runtime: Clone + Send + Sync + 'static {
    /// Return a future that resolves after the specified [Duration].
    fn delay(&self, duration: Duration) -> impl Future<Output = ()> + Send + 'static;
}

#[cfg(feature = "rt-tokio")]
#[derive(Clone)]
pub struct Tokio;

#[cfg(feature = "rt-tokio")]
impl Runtime for Tokio {
    fn delay(&self, duration: Duration) -> impl Future<Output = ()> + Send + 'static {
        tokio::time::sleep(duration)
    }
}

#[cfg(feature = "rt-std-multi-threading")]
#[derive(Clone)]
pub struct StdMultiThreading;

#[cfg(feature = "rt-std-multi-threading")]
impl Runtime for StdMultiThreading {
    fn delay(&self, duration: Duration) -> impl Future<Output = ()> + Send + 'static {
        std::thread::sleep(duration);
        async {}
    }
}
