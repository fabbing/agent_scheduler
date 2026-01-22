use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use tokio::{sync::Mutex, task::JoinHandle};
use tracing::{debug, error, trace};

use super::check::{CheckReceiver, CheckSender};
use super::*;

pub type RunnerID = usize;

#[derive(Debug)]
struct WorkerState {
    workers: HashMap<WorkerID, (Arc<Worker>, CheckSender, JoinHandle<()>)>,
    next: WorkerID,
}

#[derive(Debug)]
pub struct Runner {
    pub id: RunnerID,
    workers_state: Mutex<WorkerState>,
    tracker: Arc<RunningCheckTracker>,
    pending: Mutex<CheckReceiver>,
}

fn new_unique_id() -> WorkerID {
    static ID: AtomicUsize = AtomicUsize::new(0);
    ID.fetch_add(1, Ordering::SeqCst)
}

impl Runner {
    pub async fn new(pending: CheckReceiver, workers: Option<usize>) -> Self {
        let workers_state = WorkerState {
            workers: HashMap::new(),
            next: 0,
        };
        let mut runner = Self {
            id: new_unique_id(),
            workers_state: Mutex::new(workers_state),
            tracker: Arc::new(RunningCheckTracker::new()),
            pending: Mutex::new(pending),
        };

        let worker_count = workers.unwrap_or(4); // FIXME default from Go
        runner.ensure_min_workers(worker_count).await;

        runner
    }

    pub async fn ensure_min_workers(&mut self, count: usize) {
        debug!("Ensure minimum workers: {count}");

        let mut workers_state = self.workers_state.lock().await;

        for i in workers_state.workers.len()..count {
            let worker_id = WorkerID::try_from(i).expect("WorkerID overflow");
            let (worker, check_tx) = Worker::new(worker_id, self.id, self.tracker.clone());
            let worker = Arc::new(worker);
            let handle = worker.clone().run().await;
            let old = workers_state
                .workers
                .insert(worker_id, (worker, check_tx, handle));
            assert!(old.is_none());
        }
    }

    pub async fn run(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                trace!("Waiting to receive a check to run...");

                match self.pending.lock().await.recv().await {
                    Some(check) => {
                        let check_id = check.lock().await.id;
                        debug!("Check #{check_id} to run");
                        if let Err(err) = self.send_to_worker(check).await {
                            error!("Error sending check #{check_id}: {err}")
                        }
                    }
                    None => {
                        debug!("Shutting down...");
                        let mut workers_state = self.workers_state.lock().await;
                        let handles = workers_state
                            .workers
                            .drain()
                            .map(|(_, (_, _, h))| h)
                            .collect::<Vec<_>>(); // drop check_tx to signal shutdown
                        for handle in handles {
                            handle.await.expect("joinable worker")
                        }
                        break;
                    }
                }
            }
        })
    }

    // FIXME should wait for the first one to be ready
    pub async fn send_to_worker(&self, check: ArcMutex<Check>) -> Result<()> {
        let check_id = check.lock().await.id;

        let mut workers_state = self.workers_state.lock().await;
        let index = workers_state.next;
        let workers = &mut workers_state.workers;

        for i in 0..(workers.len() as WorkerID) {
            // FIXME overflow
            let i = (index + i) % (workers.len() as WorkerID);
            let (worker, check_tx, _) = &workers[&i];
            match check_tx.try_send(check.clone()) {
                Ok(()) => {
                    debug!(
                        "Non blocking send of check #{check_id} to worker #{}",
                        worker.id
                    );
                    return Ok(());
                }
                Err(_) => {
                    trace!("Worker #{} is busy", worker.id);
                }
            }
        }

        let (worker, check_tx, _) = &workers[&index];
        debug!(
            "Blocking send of check #{check_id} to worker #{}",
            worker.id
        );
        check_tx.send(check.clone()).await?;
        debug!("Check #{check_id} sent to worker #{}", worker.id);

        workers_state.next = (index + 1) % (workers_state.workers.len() as WorkerID);
        Ok(())
    }
}
