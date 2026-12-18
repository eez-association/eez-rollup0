//! The production fence shared by the block driver and batch observers.
//! The standalone sequencer supplies the authority when it installs a journal.
use std::{collections::BTreeMap, pin::Pin, sync::RwLock, time::Duration};

use alloy_primitives::B256;
use eyre::Result;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, MutexGuard};

/// A fence captured before starting work. Never refreshed midway through a job.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Session {
    pub term: u64,
    pub node: u64,
}

tokio::task_local! { static WORK_SESSION: Session; }

/// Serializes production, restoration and delivery outcomes. A stalled
/// operation cannot renew the watchdog simply by starting another attempt.
#[derive(Debug, Default)]
pub struct Operations {
    gate: Mutex<()>,
    work_budget: RwLock<Option<Duration>>,
}

impl Operations {
    pub async fn lock(&self) -> MutexGuard<'_, ()> {
        self.gate.lock().await
    }
    pub fn try_lock(&self) -> Result<MutexGuard<'_, ()>, tokio::sync::TryLockError> {
        self.gate.try_lock()
    }
    pub fn session() -> Option<Session> {
        WORK_SESSION.try_with(|s| *s).ok()
    }
    pub fn budget(&self) -> Duration {
        self.work_budget.read().unwrap().unwrap_or_default()
    }

    /// Budget a productive operation that can legitimately take longer than
    /// the idle health timeout. Only real progress renews the allowance.
    /// The caller holds `operations`, so scopes cannot overlap.
    pub async fn scope<F: Future>(&self, session: Session, budget: Duration, work: F) -> F::Output {
        struct ResetBudget<'a>(&'a RwLock<Option<Duration>>);
        impl Drop for ResetBudget<'_> {
            fn drop(&mut self) {
                *self.0.write().unwrap() = None;
            }
        }
        *self.work_budget.write().unwrap() = Some(budget);
        let _reset = ResetBudget(&self.work_budget);
        WORK_SESSION.scope(session, work).await
    }
}

/// Local checks protect in-process work. The journal fences durable writes,
/// and confirm verifies authority before an external action without a write.
#[async_trait::async_trait]
pub trait Authority: Send + Sync {
    fn operations(&self) -> &Operations;
    fn is_ready(&self) -> bool;
    fn local_session(&self) -> Result<Session>;
    fn is_current(&self, session: Session) -> bool;
    fn generation(&self) -> u64;
    fn pause(&self);
    fn timeout(&self) -> Duration;
    fn health_timeout(&self) -> Duration;
    async fn progress(&self);
    async fn confirm(&self, session: Session) -> Result<()>;
    async fn session(&self) -> Result<Session>;
    /// Signing epoch and the committed hash eligible for public gossip.
    fn published_head(&self) -> (u64, Option<B256>);
    /// Resolves at the first publication of the committed state after this
    /// call: each applied log entry publishes it, whether or not it changed,
    /// so callers compare [`Self::published_head`]; never, once that state is gone.
    fn committed_changed(&self) -> Pin<Box<dyn Future<Output = ()> + Send>>;
    fn checkpoint_changed(&self) -> bool;
    async fn save_checkpoint(&self, session: Session) -> Result<()>;
    fn deliveries(&self) -> BTreeMap<String, Vec<u8>>;
    fn has_delivery(&self, id: &str) -> bool;
    async fn retire(&self, session: Session, id: String) -> Result<()>;
}
