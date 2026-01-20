use std::time::Duration;

use anyhow::Result;
use tokio::sync::mpsc;
use tracing::info;

use super::*;

pub type CheckReceiver = mpsc::Receiver<ArcMutex<Check>>;
pub type CheckSender = mpsc::Sender<ArcMutex<Check>>;

pub type CheckID = u64;

// TODO make a wrapper where id & duration don't require locking
#[derive(Debug)]
pub struct Check {
    pub id: CheckID,
    pub interval: Duration,
    pub sleep: Duration,
}

impl Check {
    pub fn new(id: CheckID, interval: Duration, sleep: Duration) -> Self {
        Self {
            id,
            interval,
            sleep,
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Check<{}>: Hello, World!", self.id);
        info!(
            "Check<{}>: Going to sleep for {} sec",
            self.id,
            self.sleep.as_secs()
        );
        tokio::time::sleep(self.sleep).await;
        info!(
            "Check<{}>: Done sleeping for {} sec",
            self.id,
            self.sleep.as_secs()
        );
        Ok(())
    }
}
