// Project:   dfe-transform-vector
// File:      tests/e2e/bounded.rs
// Purpose:   Deadlines for every wait in the e2e tests
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A wait that runs over its limit panics naming the step.

use std::future::Future;
use std::ops::Deref;
use std::time::Duration;

use scalo::transport::TransportBase;
use scalo::transport::kafka::{KafkaConfig, KafkaTransport};

/// How long one call to a broker, Vector or the app gets.
const CALL: Duration = Duration::from_secs(60);

/// How long a broker container gets to start, or a command inside it to finish.
pub const BROKER: Duration = Duration::from_secs(300);

/// Boxed before the first await, so a caller's future doesn't carry the wait's own.
pub fn within<F: Future>(step: &str, wait: F) -> impl Future<Output = F::Output> {
    within_limit(step, CALL, wait)
}

pub fn within_limit<F: Future>(
    step: &str,
    limit: Duration,
    wait: F,
) -> impl Future<Output = F::Output> {
    let wait = Box::pin(wait);
    async move {
        tokio::time::timeout(limit, wait)
            .await
            .unwrap_or_else(|_| panic!("{step} did not finish within {limit:?}"))
    }
}

/// Run a blocking call on a std thread, which is left behind when it runs over
/// because a blocked tokio task would also block the runtime's shutdown.
pub async fn off_thread<T: Send + 'static>(
    step: &str,
    limit: Duration,
    call: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (done, finished) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = done.send(call());
    });
    within_limit(step, limit, finished)
        .await
        .unwrap_or_else(|_| panic!("{step} panicked"))
}

/// A transport with a consumer, whose drop can block its thread for ever.
pub struct Reader(Option<Box<KafkaTransport>>);

impl Reader {
    pub async fn open(config: &KafkaConfig) -> Result<Self, String> {
        within("building a consumer", KafkaTransport::new(config))
            .await
            .map(|transport| Self(Some(Box::new(transport))))
            .map_err(|e| e.to_string())
    }

    /// Close and drop the transport, within the limit.
    pub async fn close(mut self, step: &str) {
        if let Some(transport) = self.0.take() {
            let _ = within(step, transport.close()).await;
            off_thread(step, CALL, move || drop(transport)).await;
        }
    }
}

impl Deref for Reader {
    type Target = KafkaTransport;

    fn deref(&self) -> &KafkaTransport {
        self.0
            .as_ref()
            .unwrap_or_else(|| unreachable!("invariant: only close and drop take the transport"))
    }
}

/// A test that panics with a reader open must not drop it on its own thread.
impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(transport) = self.0.take() {
            std::thread::spawn(move || drop(transport));
        }
    }
}
