use anyhow::{Context, Result};
use clap::Parser;
use prometheus_lite::collector::{Config, run};

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let config = Config::parse();
    config.targets()?;
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .context("cannot bind listen address")?;
    eprintln!(
        "prom-lite listening on http://{} (raw history only; no PromQL)",
        listener.local_addr()?
    );
    run(config, listener, shutdown()).await
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => (), _ = terminate.recv() => () }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
