use std::sync::Arc;
use std::time::Duration;

use quanta::Instant;
use tokio::sync::RwLock as TokioRwLock;
use tracing::debug;

use super::Forwarder;
use super::pool::{
    PooledSession,
    SessionPool,
};
use crate::pod_watch::ReadyPod;
use crate::recovery::RecoverySignal;
use crate::session::Session;

impl Forwarder {
    pub(super) async fn maybe_prefetch(
        &self, session: &Arc<Session>, target_port: u16, ready: &ReadyPod,
    ) {
        // replenish spare streams if below low watermark (non-blocking
        // best-effort). `replenish_spare_streams` internally guards
        // against concurrent runs via a CAS, so spawning multiple tasks
        // is safe but wasteful.
        if session.needs_replenish() && !session.is_full() {
            let session_clone = Arc::clone(session);
            self.background_tasks.lock().await.spawn(async move {
                session_clone.replenish_spare_streams().await;
            });
        }

        // use operating capacity (scheduling cap) for prefetch threshold,
        // not the hard cap. At pool=6 × operating_max=64 this triggers
        // at ~230 active pairs (0.60 × 384).
        let capacity = session.operating_capacity();
        if capacity == 0 {
            return;
        }
        let in_use = session.in_use();
        // `capacity` and `in_use` are bounded by `operating_max * pool_size`,
        // well under 2^24 in every realistic deployment, so the f32 ratio
        // comparison is precise. Going through integers here would just
        // recompute the same threshold less readably.
        #[allow(clippy::cast_precision_loss)]
        if (in_use as f32) < (capacity as f32) * self.config.prefetch_threshold {
            return;
        }

        {
            let mut pool = self.sessions.write().await;
            if pool.prefetch_in_flight
                || pool.entries.len() >= self.config.max_sessions
                || pool.target.as_ref() != Some(ready)
            {
                return;
            }
            pool.prefetch_in_flight = true;
        }

        let pf_client = Arc::clone(&self.pf_client);
        let sessions = Arc::clone(&self.sessions);
        let namespace = Arc::clone(&self.namespace);
        let session_cancel = self.session_cancel.clone();
        let config = self.config;
        let recovery_cb = Arc::clone(&self.recovery_callback);
        let session_ready = Arc::clone(&self.session_ready);
        let target = ready.clone();

        self.background_tasks.lock().await.spawn(async move {
            debug!("forwarder: prefetching session for pod {}", target.name);
            let cb = Arc::clone(&recovery_cb);
            let open_result = pf_client
                .session(&*namespace, &target.name, target_port)
                .cancellation_token(session_cancel.child_token())
                .on_recovery(move |signal: RecoverySignal| (cb)(signal))
                .open()
                .await;

            let mut pool = sessions.write().await;
            pool.prefetch_in_flight = false;
            match open_result {
                Ok(new) => {
                    let ok = pool.entries.len() < config.max_sessions
                        && pool.target.as_ref() == Some(&target);
                    if ok {
                        pool.entries.push(PooledSession {
                            session: Arc::new(new),
                            created_at: Instant::now(),
                        });
                        pool.refresh_snapshot();
                        drop(pool);
                        session_ready.notify_waiters();
                    } else {
                        drop(pool);
                        new.cancellation_token().cancel();
                    }
                }
                Err(e) => debug!("forwarder: prefetch failed: {}", e),
            }
        });
    }

    pub(super) async fn spawn_prune(&self) {
        let sessions = Arc::clone(&self.sessions);
        let cancel = self.cancel.clone();
        let interval_dur = self.config.prune_interval;
        let idle_age = self.config.prune_idle_age;
        self.background_tasks.lock().await.spawn(async move {
            let mut interval = tokio::time::interval(interval_dur);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    _ = interval.tick() => {
                        prune_once(&sessions, idle_age).await;
                    }
                }
            }
        });
    }
}

async fn prune_once(sessions: &Arc<TokioRwLock<SessionPool>>, idle_age: Duration) {
    let dropped: Vec<_> = {
        let mut pool = sessions.write().await;
        let limit = pool.entries.len().saturating_sub(1);
        let dropped: Vec<_> = pool
            .entries
            .extract_if(.., |entry| {
                entry.session.cancellation_token().is_cancelled()
                    || (entry.session.in_use() == 0 && entry.created_at.elapsed() > idle_age)
            })
            .take(limit)
            .collect();
        if !dropped.is_empty() {
            pool.refresh_snapshot();
        }
        dropped
    };
    for pooled in dropped {
        pooled.session.cancellation_token().cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forwarder::pool::fake_session;

    async fn pool_of(sessions: &[Arc<Session>]) -> Arc<TokioRwLock<SessionPool>> {
        let mut pool = SessionPool::new();
        for session in sessions {
            pool.entries.push(PooledSession {
                session: Arc::clone(session),
                created_at: Instant::now(),
            });
        }
        pool.refresh_snapshot();
        Arc::new(TokioRwLock::new(pool))
    }

    fn pooled(pool: &SessionPool, session: &Arc<Session>) -> bool {
        pool.entries
            .iter()
            .any(|e| Arc::ptr_eq(&e.session, session))
    }

    #[tokio::test]
    async fn prune_drops_only_cancelled_sessions() {
        let dead = fake_session(8080).await;
        let live = fake_session(8080).await;
        let extra = fake_session(8080).await;
        let sessions = pool_of(&[Arc::clone(&dead), Arc::clone(&live), Arc::clone(&extra)]).await;
        dead.cancellation_token().cancel();

        prune_once(&sessions, Duration::from_secs(3600)).await;

        let pool = sessions.read().await;
        assert!(
            !pooled(&pool, &dead),
            "a cancelled session must leave the pool"
        );
        assert!(
            pooled(&pool, &live) && pooled(&pool, &extra),
            "fresh live sessions must stay"
        );
        assert!(!live.cancellation_token().is_cancelled());
        assert!(!extra.cancellation_token().is_cancelled());
        drop(pool);
        live.cancellation_token().cancel();
        extra.cancellation_token().cancel();
    }

    #[tokio::test]
    async fn prune_drops_idle_sessions_and_cancels_them_but_keeps_one() {
        let a = fake_session(8080).await;
        let b = fake_session(8080).await;
        let sessions = pool_of(&[Arc::clone(&a), Arc::clone(&b)]).await;
        tokio::time::sleep(Duration::from_millis(5)).await;

        prune_once(&sessions, Duration::ZERO).await;

        let pool = sessions.read().await;
        assert_eq!(
            pool.entries.len(),
            1,
            "the last session must never be pruned"
        );
        let kept = Arc::clone(&pool.entries[0].session);
        drop(pool);
        let gone = if Arc::ptr_eq(&kept, &a) { &b } else { &a };
        assert!(
            gone.cancellation_token().is_cancelled(),
            "a pruned session must be cancelled"
        );
        assert!(!kept.cancellation_token().is_cancelled());
        kept.cancellation_token().cancel();
    }

    #[tokio::test]
    async fn prune_keeps_a_session_in_use_whatever_its_age() {
        let busy = fake_session(8080).await;
        let idle = fake_session(8080).await;
        let spare = fake_session(8080).await;
        let _stream = tokio::time::timeout(Duration::from_secs(5), busy.connect())
            .await
            .expect("stream opens on the loopback peer")
            .expect("stream opens");
        assert!(busy.in_use() > 0);
        let sessions = pool_of(&[Arc::clone(&busy), Arc::clone(&idle), Arc::clone(&spare)]).await;
        tokio::time::sleep(Duration::from_millis(5)).await;

        prune_once(&sessions, Duration::ZERO).await;

        let pool = sessions.read().await;
        assert!(
            pooled(&pool, &busy),
            "a session carrying a stream must not be pruned"
        );
        assert_eq!(pool.entries.len(), 1);
        drop(pool);
        assert!(!busy.cancellation_token().is_cancelled());
        busy.cancellation_token().cancel();
    }
}
