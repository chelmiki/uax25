use std::fs::OpenOptions;

use eyre::Result;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use uax25::{
    Ax25IpcService, Ax25Port, PortConfig, dispatcher::Ax25Dispatcher,
    ipc::proto::ax25_daemon_server,
};

#[tokio::main]
async fn main() -> Result<()> {
    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("uax25.log")?;
    env_logger::Builder::from_default_env()
        .target(env_logger::Target::Pipe(Box::new(log_file)))
        .init();

    let (to_dispatcher, dispatcher_rx) = tokio::sync::mpsc::channel(100);

    // Spawn the dispatcher
    let mut dispatcher = Ax25Dispatcher::new(dispatcher_rx);
    tokio::spawn(async move { dispatcher.run().await });

    // Create and register port
    let serial_port = Ax25Port::new(
        PortConfig {
            name: "VGC-NR76".to_string(),
            address: "EI4JKB-7".try_into()?,
            description: "APRS VHF Port 144.800 Mhz".to_string(),
            attachment: "/dev/rfcomm0".to_string(),
            speed: 9600,
            paclen: 255,
            window: 2,
        },
        to_dispatcher.clone(),
    )
    .await?;
    log::debug!("Created port: {}", serial_port);

    // Create and register port
    let tcp_port = Ax25Port::new(
        PortConfig {
            name: "Remote Direwolf".to_string(),
            address: "EI4JKB-4".try_into()?,
            description: "VHF Baofeng via Direwolf (TCP)".to_string(),
            attachment: "tcp://127.0.0.1:8001".to_string(),
            speed: 9600,
            paclen: 255,
            window: 2,
        },
        to_dispatcher.clone(),
    )
    .await?;
    log::debug!("Created port: {}", tcp_port);

    // Spawn Ax25IpcService
    let service = Ax25IpcService::new(to_dispatcher);
    let socket_path = "/run/uax25d.sock";
    let _ = std::fs::remove_file(socket_path); // clean up a stale socket from a previous run
    let unix_listener = UnixListener::bind(socket_path)?;
    let unix_listener_stream = UnixListenerStream::new(unix_listener);
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ax25_daemon_server::Ax25DaemonServer::new(service))
            .serve_with_incoming(unix_listener_stream),
    );
    log::info!("Listening for IPC clients on {socket_path}");

    tokio::signal::ctrl_c().await?;
    log::info!("Shutting down");

    Ok(())
}
