//! Stopping a query before it finishes.
//!
//! A client cancels a query by opening a second connection and sending a
//! CancelRequest with the process id and secret key it was handed at
//! startup. The registry maps that pair to the connection's current query.
//! The same signal stops a query that outlives its statement timeout, or
//! whose client has gone away.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::channel::oneshot;
use futures::future::{self, Shared};
use futures::{FutureExt, Stream, StreamExt, stream};
use pgwire::api::cancel::CancelHandler;
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::startup::SecretKey;

type ConnectionKey = (i32, Bytes);

/// Why a query was stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// The client asked, with a CancelRequest.
    Requested,
    /// It ran longer than the statement timeout.
    TimedOut,
    /// Its client closed the connection.
    Disconnected,
}

#[derive(Default)]
pub struct CancelRegistry {
    connections: Mutex<HashMap<ConnectionKey, Arc<CurrentQuery>>>,
    /// The same queries, by the address their client connected from.
    peers: Mutex<HashMap<SocketAddr, Arc<CurrentQuery>>>,
}

/// The trigger that stops a connection's most recently started query.
#[derive(Default)]
struct CurrentQuery {
    trigger: Mutex<Option<oneshot::Sender<Stop>>>,
}

impl CurrentQuery {
    fn stop(&self, why: Stop) {
        if let Some(trigger) = lock(&self.trigger).take() {
            let _ = trigger.send(why);
        }
    }
}

/// Both mutexes guard a single insert, remove or swap, so a panic while one
/// is held cannot leave its contents half-updated; poisoning is ignored.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl CancelRegistry {
    /// Makes a connection cancellable for as long as the returned
    /// registration lives.
    pub fn register(
        self: &Arc<Self>,
        pid: i32,
        secret_key: &SecretKey,
        peer: SocketAddr,
    ) -> Registration {
        let key = (pid, secret_key.to_bytes());
        let query = Arc::<CurrentQuery>::default();
        lock(&self.connections).insert(key.clone(), query.clone());
        lock(&self.peers).insert(peer, query.clone());
        Registration {
            key,
            peer,
            query,
            registry: self.clone(),
        }
    }

    /// Stops the query of a client that has closed its connection.
    pub fn disconnected(&self, peer: SocketAddr) {
        let query = lock(&self.peers).get(&peer).cloned();
        if let Some(query) = query {
            query.stop(Stop::Disconnected);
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
        if let Some(query) = query {
            query.stop(Stop::Requested);
        }
    }
}

pub struct Registration {
    key: ConnectionKey,
    peer: SocketAddr,
    query: Arc<CurrentQuery>,
    registry: Arc<CancelRegistry>,
}

impl Registration {
    /// Marks the start of a query and returns the signal that it is to
    /// stop, which fires by itself once `timeout` has passed.
    pub fn begin_query(&self, timeout: Option<Duration>) -> Cancelled {
        let (trigger, fired) = oneshot::channel();
        *lock(&self.query.trigger) = Some(trigger);
        Cancelled {
            fired: fired.shared(),
            deadline: timeout.map(|timeout| tokio::time::Instant::now() + timeout),
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        lock(&self.registry.connections).remove(&self.key);
        lock(&self.registry.peers).remove(&self.peer);
    }
}

/// The signal that one query is to stop.
#[derive(Clone)]
pub struct Cancelled {
    fired: Shared<oneshot::Receiver<Stop>>,
    /// When the query's statement timeout runs out.
    deadline: Option<tokio::time::Instant>,
}

impl Cancelled {
    /// Resolves when the query is to stop, and never otherwise.
    pub async fn wait(self) -> Stop {
        let fired = async {
            match self.fired.await {
                Ok(why) => why,
                // The trigger was dropped unused: the connection started
                // another query, or closed, without stopping this one.
                Err(_) => future::pending().await,
            }
        };
        match self.deadline {
            Some(deadline) => tokio::select! {
                why = fired => why,
                () = tokio::time::sleep_until(deadline) => Stop::TimedOut,
            },
            None => fired.await,
        }
    }
}

/// Marks the point where [`until_cancelled`] cut a stream short, and why.
pub struct Interrupted(pub Stop);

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
            why = &mut cancelled => Some((Err(Interrupted(why)), None)),
            item = stream.next() => Some((Ok(item?), Some((stream, cancelled)))),
        }
    })
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::*;

    fn peer() -> SocketAddr {
        "127.0.0.1:50000".parse().unwrap()
    }

    fn cancel_request(pid: i32, secret_key: i32) -> CancelRequest {
        CancelRequest::new(pid, SecretKey::I32(secret_key))
    }

    #[tokio::test]
    async fn cancel_request_fires_the_current_query() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());
        let cancelled = registration.begin_query(None);

        registry.on_cancel_request(cancel_request(7, 41)).await;
        registry.on_cancel_request(cancel_request(8, 42)).await;
        assert!(poll!(Box::pin(cancelled.clone().wait())).is_pending());

        registry.on_cancel_request(cancel_request(7, 42)).await;
        assert!(poll!(Box::pin(cancelled.wait())).is_ready());
    }

    #[tokio::test]
    async fn a_cancel_between_queries_does_not_hit_the_next_one() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());

        drop(registration.begin_query(None));
        registry.on_cancel_request(cancel_request(7, 42)).await;

        let next = registration.begin_query(None);
        assert!(poll!(Box::pin(next.wait())).is_pending());
    }

    #[tokio::test]
    async fn starting_a_query_does_not_cancel_the_previous_one() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());

        let first = registration.begin_query(None);
        let _second = registration.begin_query(None);
        assert!(poll!(Box::pin(first.wait())).is_pending());
    }

    #[tokio::test]
    async fn closed_connections_are_forgotten() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());
        assert_eq!(lock(&registry.connections).len(), 1);

        drop(registration);
        assert!(lock(&registry.connections).is_empty());
    }

    #[tokio::test]
    async fn until_cancelled_cuts_the_stream_and_drops_it() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());
        let cancelled = registration.begin_query(None);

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
        assert!(matches!(
            guarded.next().await,
            Some(Err(Interrupted(Stop::Requested)))
        ));
        // The sender lived inside the stream's state: a closed channel
        // proves the stream was dropped, not merely abandoned.
        assert!(was_dropped.try_recv().is_err());
        assert!(guarded.next().await.is_none());
    }

    #[tokio::test]
    async fn a_query_stops_itself_when_its_timeout_runs_out() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());

        let unlimited = registration.begin_query(None);
        let limited = registration.begin_query(Some(Duration::from_millis(50)));
        let mut waiting = Box::pin(limited.clone().wait());
        assert!(poll!(&mut waiting).is_pending());

        assert_eq!(waiting.await, Stop::TimedOut);
        // Every holder of the signal sees it, and other queries do not.
        assert_eq!(limited.wait().await, Stop::TimedOut);
        assert!(poll!(Box::pin(unlimited.wait())).is_pending());
    }

    #[tokio::test]
    async fn a_closed_connection_stops_its_query() {
        let registry = Arc::new(CancelRegistry::default());
        let registration = registry.register(7, &SecretKey::I32(42), peer());
        let cancelled = registration.begin_query(None);

        registry.disconnected("127.0.0.1:50001".parse().unwrap());
        assert!(poll!(Box::pin(cancelled.clone().wait())).is_pending());

        registry.disconnected(peer());
        assert_eq!(cancelled.wait().await, Stop::Disconnected);

        drop(registration);
        assert!(lock(&registry.peers).is_empty());
    }
}
