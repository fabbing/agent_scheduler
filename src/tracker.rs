use std::collections::HashMap;
use std::sync::Mutex;
use tracing::{error, info};

use super::*;

#[derive(Debug)]
pub struct RunningCheckTracker {
    running: Mutex<HashMap<CheckID, ArcMutex<Check>>>,
}

impl RunningCheckTracker {
    pub fn new() -> Self {
        Self {
            running: Mutex::new(HashMap::new()),
        }
    }

    pub async fn add_check(&self, check: ArcMutex<Check>) -> bool {
        let id = check.lock().await.id;

        let mut running = self.running.lock().unwrap();
        if running.contains_key(&id) {
            info!("check #{} already present", id);
            return false;
        }
        running.insert(id, check.clone());
        true
    }

    pub async fn remove_check(&self, check: ArcMutex<Check>) {
        let id = check.lock().await.id;

        let mut running = self.running.lock().unwrap();
        let maybe_check = running.remove(&id);
        if maybe_check.is_none() {
            error!("check #{id} is not tracked")
        }
    }

    pub fn is_running(&self, id: CheckID) -> bool {
        let running = self.running.lock().unwrap();
        running.contains_key(&id)
    }
}
