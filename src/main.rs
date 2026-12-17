use std::{sync::Arc, time::Duration};

use futures::FutureExt;
use tinychain::{auth::KeyringActorResolver, http::HttpServer};

mod config;
mod discovery;
mod trusted_installers;

use config::Config;
#[cfg(feature = "mdns")]
use discovery::MdnsService;
use discovery::{discover_k8s_peers, seed_peers};
use trusted_installers::{
    TrustedInstallerPolicy, bootstrap_trusted_installers, load_trusted_installers,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if !cfg!(panic = "abort") {
        return Err("tc-server requires panic=abort; rebuild with the application profile".into());
    }

    let config = Config::parse()?;
    #[cfg(unix)]
    let shutdown_signal = {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        async move {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = interrupt.recv() => {},
            }
        }
    };

    #[cfg(not(unix))]
    let shutdown_signal = async {
        if let Err(cause) = tokio::signal::ctrl_c().await {
            // A failed signal handler must still drain active work before exit.
            eprintln!("signal handler failed: {cause}");
        }
    };

    let stop_bootstrap = tokio_util::sync::CancellationToken::new();
    let mut bootstrap_task = None;
    let bind = config.bind_addr()?;
    let mut limits = tinychain::HostLimits {
        transaction_ttl: Duration::from_secs(config.request_ttl_secs),
        ..tinychain::HostLimits::default()
    };
    limits.ingress.request_body_bytes = config.max_request_bytes;

    let trusted_installers = load_trusted_installers(&config)?;
    let installer_policy = TrustedInstallerPolicy::from_installers(&trusted_installers)?;

    let keyring =
        bootstrap_trusted_installers(KeyringActorResolver::default(), &trusted_installers)?;

    let listener = std::net::TcpListener::bind(bind)?;
    listener.set_nonblocking(true)?;
    let bound = listener.local_addr()?;
    let advertised = config.advertise_ip.unwrap_or(bound.ip());
    let advertised = (!advertised.is_unspecified()).then_some(advertised);
    let mut peers = config.peers;

    #[cfg(feature = "mdns")]
    let mut mdns = if config.mdns {
        Some(MdnsService::new()?)
    } else {
        None
    };

    if let Some(k8s_dns) = &config.k8s_dns {
        let port = config.k8s_port.unwrap_or(bound.port());
        peers.extend(discover_k8s_peers(k8s_dns, port, limits.execution.request_deadline).await?);
    }

    #[cfg(feature = "mdns")]
    if let Some(mdns) = &mdns {
        peers.extend(mdns.discover(Duration::from_secs(2)).await?);
    }

    let mut scheduled = std::collections::HashSet::new();
    let local_origins = [
        advertised,
        Some(bound.ip()).filter(|ip| !ip.is_unspecified()),
    ]
    .into_iter()
    .flatten()
    .map(|ip| format!("http://{}", std::net::SocketAddr::new(ip, bound.port())).parse())
    .collect::<Result<Vec<_>, _>>()?;

    let self_endpoint = seed_peers(&mut peers, &local_origins, &mut scheduled)?;

    let gateway = Arc::new(tinychain::HttpGateway);
    let kernel = tinychain::Kernel::open(
        tinychain::KernelOptions {
            data_dir: &config.data_dir,
            workspace: &config.workspace,
            host_id: &config.host_id,
            limits,
            actors: keyring,
            gateway,
            local_origins,
            psk_keys: &config.psk_keys,
            bootstrap_required: !peers.is_empty(),
        },
        Some(Box::new(move |auth| installer_policy.check(auth))),
    )
    .await?;

    if let Some(self_endpoint) = self_endpoint {
        let bootstrap = kernel.clone();
        let stopping = stop_bootstrap.clone();
        bootstrap_task = Some(tokio::spawn(async move {
            let mut pending = std::collections::VecDeque::from(peers);
            let mut delay = Duration::from_millis(250);
            loop {
                if stopping.is_cancelled() {
                    return;
                }

                let mut failed = Vec::new();
                let mut succeeded = false;
                while let Some(seed) = pending.pop_front() {
                    if stopping.is_cancelled() {
                        return;
                    }

                    // Keep recursive discovery and recovery futures out of the scheduler frame.
                    match bootstrap
                        .bootstrap_seed(&seed, self_endpoint.clone())
                        .boxed()
                        .await
                    {
                        Ok(discovered) => {
                            succeeded = true;
                            pending.extend(
                                discovered
                                    .into_iter()
                                    .filter(|peer| scheduled.insert(peer.clone())),
                            );
                        }
                        Err(error) => {
                            eprintln!("seed bootstrap from {seed} failed: {error}");
                            failed.push(seed);
                        }
                    }
                }

                if succeeded {
                    return;
                }

                tokio::select! {
                    _ = stopping.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {},
                }

                delay = (delay * 2).min(Duration::from_secs(10));
                pending.extend(failed);
            }
        }));
    }

    #[cfg(feature = "mdns")]
    if let (Some(mdns), Some(advertise_ip)) = (&mut mdns, advertised) {
        match mdns.advertise(config.host_id.as_str(), advertise_ip, bound.port()) {
            Ok(()) => {}
            Err(err) => eprintln!("mdns advertise failed: {err}"),
        }
    }

    let stopping = kernel.clone();
    let stop_retries = stop_bootstrap.clone();
    let result = HttpServer::new(kernel.clone())
        .serve_listener_with_shutdown(listener, async move {
            shutdown_signal.await;
            stopping.begin_shutdown();
            stop_retries.cancel();
            #[cfg(feature = "mdns")]
            drop(mdns);
        })
        .await;

    stop_bootstrap.cancel();
    if let Some(task) = bootstrap_task {
        task.await?;
    }

    kernel.shutdown().await;
    result?;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/support/main_tests.rs"]
mod main_tests;
