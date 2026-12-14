//! One caller loads a key while the others wait without parking a rayon worker.
//!
//! Both a file parse and a bar aggregation use the rayon pool, so a waiter
//! parked on a lock would hold a worker the leader's jobs need.  A waiter
//! therefore yields instead, and a caller outside the pool sleeps briefly.
//! The flag is released by `Drop`, so a failed or panicking load does not wedge
//! later callers.

use std::{
    collections::HashMap,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// The gates currently held, keyed by the work they guard.
static GATES: LazyLock<Mutex<HashMap<Vec<u8>, Arc<AtomicBool>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Wait for another caller's load to publish its result.
pub fn wait_for_leader() {
    if rayon::current_thread_index().is_some() {
        rayon::yield_now();
    } else {
        std::thread::sleep(Duration::from_micros(200));
    }
}

/// The right to run one load, cleared on drop.
pub struct Leader {
    key: Vec<u8>,
    flag: Arc<AtomicBool>,
}

/// Take the gate for `key`, or `None` when another caller holds it.
pub fn take(key: Vec<u8>) -> Option<Leader> {
    let mut gates = GATES
        .lock()
        .expect("the shared-load gates are never poisoned");
    let flag = Arc::clone(
        gates
            .entry(key.clone())
            .or_insert_with(|| Arc::new(AtomicBool::new(false))),
    );
    if flag.swap(true, Ordering::AcqRel) {
        return None;
    }
    drop(gates);
    Some(Leader { key, flag })
}

impl Drop for Leader {
    fn drop(&mut self) {
        let Ok(mut gates) = GATES.lock() else {
            self.flag.store(false, Ordering::Release);
            return;
        };
        // Clear and remove under the same lock that `take` uses, so no caller
        // can acquire this flag between the two steps.
        self.flag.store(false, Ordering::Release);
        if gates
            .get(&self.key)
            .is_some_and(|flag| Arc::ptr_eq(flag, &self.flag))
        {
            gates.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_take_keeps_the_leader() {
        let key = b"failed take keeps leader".to_vec();
        let leader = take(key.clone()).expect("the first take wins");
        for _ in 0..8 {
            assert!(take(key.clone()).is_none(), "the flag stays taken");
        }
        drop(leader);
        assert!(take(key).is_some(), "the next take wins after release");
    }

    #[test]
    fn different_keys_load_independently() {
        let first = take(b"independent key one".to_vec()).expect("first key");
        let second = take(b"independent key two".to_vec()).expect("second key");
        drop((first, second));
    }

    #[test]
    fn an_idle_gate_is_removed() {
        let key = b"an idle gate is removed".to_vec();
        drop(take(key.clone()).expect("the first take wins"));
        let present = {
            let gates = GATES
                .lock()
                .expect("the shared-load gates are never poisoned");
            gates.contains_key(&key)
        };
        assert!(!present);
    }
}
