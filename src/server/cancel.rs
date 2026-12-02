//! Query cancellation.
//!
//! A client cancels a query by opening a second connection and sending a
//! CancelRequest with the process id and secret key it was handed at
//! startup. The registry maps that pair to the connection's current query.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::channel::oneshot;
use futures::future::{self, Shared};
use futures::{FutureExt, Stream, StreamExt, stream};
use pgwire::api::cancel::CancelHandler;
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::startup::SecretKey;

type ConnectionKey = (i32, Bytes);

#[derive(Default)]
pub struct CancelRegistry {
    connections: Mutex<HashMap<ConnectionKey, Arc<CurrentQuery>>>,
}

/// The cancel trigger of a connection's most recently started query.
#[derive(Default)]
struct CurrentQuery {
    trigger: Mutex<Option<oneshot::Sender<()>>>,
}

/// Both mutexes guard a single insert, remove or swap, so a panic while one
/// is held cannot leave its contents half-updated; poisoning is ignored.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl CancelRegistry {
    /// Makes a connection cancellable for as long as the returned
    /// registration lives.
    pub fn register(self: &Arc<Self>, pid: i32, secret_key: &SecretKey) -> Registration {
        let key = (pid, secret_key.to_bytes());
        let query = Arc::<CurrentQuery>::default();
        lock(&self.connections).insert(key.clone(), query.clone());
        Registration {
            key,
            query,
            registry: self.clone(),
        }
    }
}

#[async_trait]
impl CancelHandler for CancelRegistry {
    async fn on_cancel_request(&self, request: CancelRequest) {
        let key = (request.pid, request.secret_key.to_bytes());
        let query = lock(&self.connections).get(&key).cloned();
        // A request that matches nothing is ignored silently, as PostgreSQL
        // does: any reply would let a stranger probe for valid keys.
        if let Some(query) = query
            && let Some(trigger) = lock(&query.trigger).take()
        {
            let _ = trigger.send(());
        }
    }
}

pub struct Registration {
    key: ConnectionKey,
    query: Arc<CurrentQuery>,
    registry: Arc<CancelRegistry>,
}

impl Registration {
    /// Marks the start of a query and returns its cancellation signal.
    pub fn begin_query(&self) -> Cancelled {
        let (trigger, fired) = oneshot::channel();
        *lock(&self.query.trigger) = Some(trigger);
        Cancelled(fired.shared())
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        lock(&self.registry.connections).remove(&self.key);
    }
}

/// The cancellation signal of one query.
#[derive(Clone)]
pub struct Cancelled(Shared<oneshot::Receiver<()>>);

impl Cancelled {
    /// Resolves when the query is cancelled, and never otherwise.
    pub async fn wait(self) {
        // An error means the trigger was dropped unused: the connection
        // started another query, or closed, without cancelling this one.
        if self.0.await.is_err() {
            future::pending::<()>().await;
        }
    }
}

/// Marks the point where [`until_cancelled`] cut a stream short.
pub struct Interrupted;

/// Passes `stream` through until `cancelled` fires, then yields
/// [`Interrupted`] and ends. The inner stream is dropped at that moment,
/// which is what stops the work producing it.
pub fn until_cancelled<S>(
    stream: S,
    cancelled: Cancelled,
) -> impl Stream<Item = Result<S::Item, Interrupted>>
where
    S: Stream + Unpin,
{
    let state = Some((stream, Box::pin(cancelled.wait())));
    stream::unfold(state, |state| async move {
        let (mut stream, mut cancelled) = state?;
        tokio::select! {
            biased;
            () = &mut cancelled => Some((Err(Interrupted), None)),
            item = stream.next() => Some((Ok(item?), Some((stream, cancelled)))),
        }
    })
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::*;

    fn cancel_request(pid: i32, secret_key: i32) -> CancelRequest {
        CancelRequest::new(pid, SecretKey::I32(secret_key))
    }

    #[tokio::test]
    async fn cancel_request_fires_the_current_query() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42));
        let cancelled = registration.begin_query();

        registry.on_cancel_request(cancel_request(7, 41)).await;
        registry.on_cancel_request(cancel_request(8, 42)).await;
        assert!(poll!(Box::pin(cancelled.clone().wait())).is_pending());

        registry.on_cancel_request(cancel_request(7, 42)).await;
        assert!(poll!(Box::pin(cancelled.wait())).is_ready());
    }

    #[tokio::test]
    async fn a_cancel_between_queries_does_not_hit_the_next_one() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42));

        drop(registration.begin_query());
        registry.on_cancel_request(cancel_request(7, 42)).await;

        let next = registration.begin_query();
        assert!(poll!(Box::pin(next.wait())).is_pending());
    }

    #[tokio::test]
    async fn starting_a_query_does_not_cancel_the_previous_one() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42));

        let first = registration.begin_query();
        let _second = registration.begin_query();
        assert!(poll!(Box::pin(first.wait())).is_pending());
    }

    #[tokio::test]
    async fn closed_connections_are_forgotten() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42));
        assert_eq!(lock(&registry.connections).len(), 1);

        drop(registration);
        assert!(lock(&registry.connections).is_empty());
    }

    #[tokio::test]
    async fn until_cancelled_cuts_the_stream_and_drops_it() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42));
        let cancelled = registration.begin_query();

        // An endless stream that reports when it is dropped.
        let (dropped, mut was_dropped) = oneshot::channel::<()>();
        let endless = stream::unfold((0_u32, dropped), |(next, dropped)| async move {
            tokio::task::yield_now().await;
            Some((next, (next + 1, dropped)))
        });
        let mut guarded = Box::pin(until_cancelled(Box::pin(endless), cancelled));

        assert!(matches!(guarded.next().await, Some(Ok(0))));
        assert!(matches!(guarded.next().await, Some(Ok(1))));
        registry.on_cancel_request(cancel_request(7, 42)).await;
        assert!(matches!(guarded.next().await, Some(Err(Interrupted))));
        // The sender lived inside the stream's state: a closed channel
        // proves the stream was dropped, not merely abandoned.
        assert!(was_dropped.try_recv().is_err());
        assert!(guarded.next().await.is_none());
    }
}
