use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::Mutex;
use tracing::{Level, info};

use ::scheduler::runner::Runner;
use ::scheduler::*;

#[tokio::main]
async fn main() -> Result<()> {
    let my_subscriber = tracing_subscriber::fmt()
        .with_max_level(Level::TRACE)
        .finish();
    tracing::subscriber::set_global_default(my_subscriber).expect("setting tracing default failed");

    info!("Hello, world!");

    let mut scheduler = Scheduler::new();
    let runner = Runner::new(scheduler.get_checks_rx(), None).await;

    let scheduler = Arc::new(scheduler);
    let runner = Arc::new(runner);

    runner.clone().run().await;

    let check1 = Check {
        id: 42,
        interval: Duration::from_secs(5),
        sleep: Duration::from_secs(6),
    };
    let check2 = Check {
        id: 43,
        interval: Duration::from_secs(5),
        sleep: Duration::from_secs(6)
    };

    scheduler.clone().enter(Arc::new(Mutex::new(check1))).await;
    scheduler.clone().enter(Arc::new(Mutex::new(check2))).await;

    tokio::spawn({
        let sched = scheduler.clone();
        async move {
            tokio::time::sleep(Duration::from_secs(13)).await;
            info!("Cancelling check!");
            sched.cancel(42).await
        }
    });

    scheduler.run().await;

    info!("Bye world.");
    Ok(())
}
