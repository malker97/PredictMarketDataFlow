use std::future::Future;

use tokio::sync::watch;

/// Sticky, cooperative stop request shared by async acquisition and blocking proof work.
/// This is process control only; it is never part of an evidence document.
#[derive(Clone, Debug)]
pub struct ProofCancellation(watch::Sender<bool>);

impl Default for ProofCancellation {
    fn default() -> Self {
        Self(watch::channel(false).0)
    }
}

impl ProofCancellation {
    pub fn request_stop(&self) {
        self.0.send_replace(true);
    }

    #[must_use]
    pub fn is_requested(&self) -> bool {
        *self.0.borrow()
    }

    pub async fn cancelled(&self) {
        let mut receiver = self.0.subscribe();
        let _ = receiver.wait_for(|stopped| *stopped).await;
    }

    /// Cancel only ordinary async work. Never use this to drop a blocking task's join handle.
    /// An already-ready result wins so a completed observation is not lost on shutdown.
    pub async fn run<F: Future>(&self, work: F) -> Option<F::Output> {
        if self.is_requested() {
            return None;
        }
        tokio::select! {
            biased;
            result = work => Some(result),
            () = self.cancelled() => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_is_sticky_for_new_waiters_and_cancels_pending_work() {
        let stop = ProofCancellation::default();
        let other = stop.clone();
        let (result, ()) = tokio::join!(stop.run(std::future::pending::<()>()), async {
            tokio::task::yield_now().await;
            other.request_stop();
        });
        assert_eq!(result, None);
        stop.cancelled().await;
        assert_eq!(stop.run(async { 1 }).await, None);
    }
}
