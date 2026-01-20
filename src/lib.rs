use std::sync::Arc;
use tokio::sync::Mutex;

pub mod check;
pub mod job;
pub mod runner;
pub mod scheduler;
pub mod tracker;
pub mod worker;

pub type ArcMutex<T> = Arc<Mutex<T>>;

pub use check::{Check, CheckID};
pub use scheduler::Scheduler;
pub use tracker::RunningCheckTracker;
pub use worker::{Worker, WorkerID};
