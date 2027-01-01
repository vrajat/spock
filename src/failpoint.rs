//! Reusable test hooks for pausing or failing at a chosen operation step.

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;

use crate::{Error, Result};

/// What a [`Failpoint`] does when its step is reached.
#[derive(Clone, Debug)]
pub enum Action {
    /// Return an I/O error.
    Fail,
    /// Signal [`Pause::reached`], then wait for [`Pause::resume`].
    Pause(Arc<Pause>),
}

/// A rendezvous for a paused operation: the test waits for `reached`, then calls `resume`.
#[derive(Debug, Default)]
pub struct Pause {
    reached: Notify,
    resume: Notify,
}

impl Pause {
    pub fn new() -> Arc<Pause> {
        Arc::default()
    }

    /// Waits until the operation is paused.
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Lets the paused operation go on.
    pub fn resume(&self) {
        self.resume.notify_one();
    }
}

/// A test hook: acts once, the first time its step is reached.
#[derive(Clone, Debug)]
pub struct Failpoint<S> {
    step: S,
    action: Action,
    fired: Arc<AtomicBool>,
}

impl<S: Copy + PartialEq + Debug> Failpoint<S> {
    pub fn fail(step: S) -> Failpoint<S> {
        Failpoint::new(step, Action::Fail)
    }

    pub fn pause(step: S, pause: Arc<Pause>) -> Failpoint<S> {
        Failpoint::new(step, Action::Pause(pause))
    }

    fn new(step: S, action: Action) -> Failpoint<S> {
        Failpoint {
            step,
            action,
            fired: Arc::default(),
        }
    }

    /// Acts if this failpoint is set for `step` and has not fired.
    pub(crate) async fn hit(&self, step: S) -> Result<()> {
        if self.step != step || self.fired.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        match &self.action {
            Action::Fail => Err(Error::Io(std::io::Error::other(format!(
                "injected failure at {step:?}"
            )))),
            Action::Pause(p) => {
                p.reached.notify_one();
                p.resume.notified().await;
                Ok(())
            }
        }
    }
}
