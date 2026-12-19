// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Process-local exclusion for physical shard reads, publication and deletion.
//!
//! One registry belongs to an opened PG and is shared by its locked store and
//! unlocked file-IO facade. It is not durable write authority: a delayed request
//! must still pass its effect fence after acquiring access. No registry lock is
//! held across IO, and unrelated shard keys do not exclude each other.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock, TryLockError};

use crate::{error::StoreError, ShardKey};

#[cfg(test)]
pub(in crate::node_runtime) mod test_hook {
    use crate::ShardKey;
    use std::cell::RefCell;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(in crate::node_runtime) enum Point {
        PublishWaiting,
        DeleteWaiting,
        DeleteAcquired,
    }

    type Hook = Box<dyn FnMut(Point, &ShardKey)>;
    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(super) fn run(point: Point, key: &ShardKey) {
        HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook(point, key);
            }
        });
    }

    pub(in crate::node_runtime) fn with_hook<T>(
        hook: impl FnMut(Point, &ShardKey) + 'static,
        action: impl FnOnce() -> T,
    ) -> T {
        struct Reset(Option<Hook>);
        impl Drop for Reset {
            fn drop(&mut self) {
                HOOK.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }
        let _reset = Reset(HOOK.with(|slot| slot.replace(Some(Box::new(hook)))));
        action()
    }
}

#[cfg(test)]
type MutationHook = Box<dyn FnOnce(&ShardKey) + Send>;

#[derive(Default)]
pub(in crate::node_runtime) struct ShardFileMutations {
    entries: Mutex<HashMap<ShardKey, Access>>,
    // Rebuilt from the PG's durable revocation table before serving file I/O.
    revoked: RwLock<HashSet<ShardKey>>,
    #[cfg(test)]
    before_delete_wait: Mutex<Option<MutationHook>>,
    #[cfg(test)]
    before_publish_wait: Mutex<Option<MutationHook>>,
    #[cfg(test)]
    after_entry_release: Mutex<Option<MutationHook>>,
}

// The registry selects the node and PG. ShardKey (including its index)
// selects the filename, independently of the epoch used to authorize IO.
// Never wait for a session to release a pin while holding a PG lock.
enum Access {
    Readers(usize),
    Mutations(Arc<RwLock<()>>),
}

pub(in crate::node_runtime) struct ShardReadPin {
    registry: Arc<ShardFileMutations>,
    key: ShardKey,
}

impl Drop for ShardReadPin {
    fn drop(&mut self) {
        let mut entries = self
            .registry
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(Access::Readers(count)) = entries.get_mut(&self.key) else {
            unreachable!("live pin owns a reader count")
        };
        *count -= 1;
        if *count == 0 {
            entries.remove(&self.key);
        }
    }
}

pub(in crate::node_runtime) struct Entry<'a> {
    registry: &'a ShardFileMutations,
    key: ShardKey,
    // Taken only by Drop, so its reference can be released under the registry mutex.
    lock: Option<Arc<RwLock<()>>>,
}

impl Entry<'_> {
    fn lock(&self) -> &RwLock<()> {
        self.lock.as_ref().expect("live entry owns its lock")
    }
}

impl ShardFileMutations {
    pub(super) fn record_revocation(&self, key: ShardKey) {
        self.revoked.write().unwrap().insert(key);
    }

    pub(super) fn forget_revocation(&self, key: &ShardKey) {
        self.revoked.write().unwrap().remove(key);
    }

    pub(in crate::node_runtime) fn has_revocations(&self) -> bool {
        !self.revoked.read().unwrap().is_empty()
    }

    pub(in crate::node_runtime) fn require_write_allowed(
        &self,
        key: &ShardKey,
    ) -> Result<(), StoreError> {
        if self.revoked.read().unwrap().contains(key) {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn pin(
        self: &Arc<Self>,
        key: &ShardKey,
    ) -> Result<ShardReadPin, StoreError> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let Access::Readers(count) = entries.entry(key.clone()).or_insert(Access::Readers(0))
        else {
            return Err(StoreError::ShardMutationInProgress);
        };
        *count += 1;
        Ok(ShardReadPin {
            registry: Arc::clone(self),
            key: key.clone(),
        })
    }

    pub(in crate::node_runtime) fn entry(&self, key: &ShardKey) -> Result<Entry<'_>, StoreError> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let Access::Mutations(lock) = entries
            .entry(key.clone())
            .or_insert_with(|| Access::Mutations(Arc::default()))
        else {
            return Err(StoreError::ShardReadInProgress);
        };
        Ok(Entry {
            registry: self,
            key: key.clone(),
            lock: Some(Arc::clone(lock)),
        })
    }
}

impl Entry<'_> {
    pub(in crate::node_runtime) fn publish<T>(self, action: impl FnOnce() -> T) -> T {
        #[cfg(test)]
        let key = &self.key;
        // Concurrent exact publications keep the existing hard-link semantics.
        // Poison carries no protected data here: unwind has ended that IO task.
        let _guard = match self.lock().try_read() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
            Err(TryLockError::WouldBlock) => {
                #[cfg(test)]
                {
                    test_hook::run(test_hook::Point::PublishWaiting, key);
                    let hook = self.registry.before_publish_wait.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook(key);
                    }
                }
                self.lock()
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
            }
        };
        action()
    }

    pub(in crate::node_runtime) fn delete<T>(self, action: impl FnOnce() -> T) -> T {
        #[cfg(test)]
        let key = &self.key;
        let _guard = match self.lock().try_write() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
            Err(TryLockError::WouldBlock) => {
                #[cfg(test)]
                {
                    test_hook::run(test_hook::Point::DeleteWaiting, key);
                    let hook = self.registry.before_delete_wait.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook(key);
                    }
                }
                self.lock()
                    .write()
                    .unwrap_or_else(|error| error.into_inner())
            }
        };
        #[cfg(test)]
        test_hook::run(test_hook::Point::DeleteAcquired, key);
        action()
    }
}

impl Drop for Entry<'_> {
    fn drop(&mut self) {
        // The read/write guard drops before this entry. Hold the registry mutex
        // while checking and releasing the strong ref. Otherwise two finishers
        // can each count the other's ref and both skip removal before their
        // fields drop. Acquisition also cannot race removal and create a second
        // lock for the key.
        let mut entries = self
            .registry
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let lock = self.lock.take().expect("live entry owns its lock");
        if Arc::strong_count(&lock) == 2 {
            entries.remove(&self.key);
        }
        drop(lock);
        drop(entries);
        #[cfg(test)]
        {
            let hook = self.registry.after_entry_release.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(&self.key);
            }
        }
    }
}

#[cfg(test)]
#[path = "shard_file_mutations_tests.rs"]
mod tests;
