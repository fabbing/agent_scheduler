use tokio::{sync::Mutex, sync::mpsc, task::JoinHandle};
use tracing::{debug, error, info, trace};

use super::check::{CheckReceiver, CheckSender};
use super::*;

pub type WorkerID = u16;

#[derive(Debug)]
pub struct Worker {
    pub id: WorkerID,
    check_rx: Mutex<CheckReceiver>,
    pub check_tx: CheckSender,
    tracker: Arc<RunningCheckTracker>,
}

impl Worker {
    pub fn new(id: WorkerID, tracker: Arc<RunningCheckTracker>) -> Self {
        trace!("New with id #{id}");

        let (check_tx, check_rx) = mpsc::channel(1);
        Worker {
            id,
            check_rx: Mutex::new(check_rx),
            check_tx,
            tracker,
        }
    }

    pub async fn run(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move { self.run_impl().await })
    }

    async fn run_impl(self: Arc<Self>) {
        let mut check_rx = self.check_rx.lock().await;

        loop {
            match check_rx.recv().await {
                Some(check) => {
                    let id = check.lock().await.id;
                    debug!("Woker<{}>: Check #{id} to run", self.id);

                    if self.tracker.is_running(id) {
                        info!(
                            "Woker<{}>: Check #{id} is already running, skipping",
                            self.id
                        );
                        break;
                    }

                    let _ = self.tracker.add_check(check.clone()); // FIXME err
                    {
                        let _ = check.lock().await.run().await; // FIXME err
                    }
                    self.tracker.remove_check(check).await
                }
                None => {
                    error!("Woker<{}>: Unexpected close of checks channel", self.id);
                    break;
                }
            }
        }
    }
}
