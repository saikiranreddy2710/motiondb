//! Each PostgreSQL socket leases one session until disconnect.
use std::sync::{Arc, RwLock};

use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::database::{Database, Session, SessionId, DEFAULT_DATABASE_NAME};

/// Bounded pool with FIFO admission and rollback on disconnect.
pub struct SessionPool {
    db: Arc<Database>,
    slots: Arc<Semaphore>,
    idle: Mutex<Vec<SessionId>>,
}

impl SessionPool {
    /// Construct a pool with a positive connection limit.
    pub fn new(db: Arc<Database>, capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            db,
            slots: Arc::new(Semaphore::new(capacity.max(1))),
            idle: Mutex::new(Vec::new()),
        })
    }

    /// Wait for an available session.
    pub async fn acquire(self: &Arc<Self>) -> Lease {
        let permit = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("pool is open");
        self.checkout(permit)
    }

    pub(crate) fn single(db: Arc<Database>) -> Lease {
        let pool = Self::new(db, 1);
        let permit = pool.slots.clone().try_acquire_owned().unwrap();
        pool.checkout(permit)
    }

    fn checkout(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Lease {
        let (id, session) = loop {
            let id = self
                .idle
                .lock()
                .pop()
                .unwrap_or_else(|| self.db.create_session(DEFAULT_DATABASE_NAME));
            if let Some(session) = self.db.get_session(id) {
                break (id, session);
            }
        };
        Lease {
            id,
            session,
            pool: self.clone(),
            _permit: permit,
        }
    }
}

impl Drop for SessionPool {
    fn drop(&mut self) {
        for id in self.idle.get_mut().drain(..) {
            self.db.close_session(id);
        }
    }
}

/// Exclusive use of a pooled session.
pub struct Lease {
    id: SessionId,
    pub(crate) session: Arc<RwLock<Session>>,
    pool: Arc<SessionPool>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let clean = self
            .session
            .write()
            .is_ok_and(|mut s| s.reset_for_pool().is_ok());
        if clean {
            self.pool.idle.lock().push(self.id);
        } else {
            self.pool.db.close_session(self.id);
        }
    }
}
