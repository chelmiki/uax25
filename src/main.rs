use std::fs::OpenOptions;
use std::time::Duration;

use eyre::Result;
use uax25::{
    Address, Ax25Port, Ax25Socket, Datagram, PortConfig, PortId, SocketType,
    dispatcher::Ax25Dispatcher,
};

const PID_NO_LAYER_3: u8 = 0xF0;

fn print_datagram(datagram: &Datagram) {
    println!(
        "{} --> {} (pid {:#04x}, port {}): {}",
        datagram.source,
        datagram.destination,
        datagram.pid,
        datagram.port_id,
        datagram
            .payload
            .iter()
            .map(|&b| b as char)
            .collect::<String>()
    );
}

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

    let serial_address: Address = "EI4JKB-7".try_into()?;
    let baofeng_address: Address = "EI4JKB-4".try_into()?;

    let serial_socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        to_dispatcher.clone(),
        100,
    );
    serial_socket
        .bind(
            serial_address.clone(),
            Some(PortId::new("VGC-NR76".to_string())),
        )
        .await?;
    log::info!("Bound socket to {serial_address}");

    let baofeng_socket = Ax25Socket::new(SocketType::Datagram, PID_NO_LAYER_3, to_dispatcher, 100);
    baofeng_socket
        .bind(
            baofeng_address.clone(),
            Some(PortId::new("Remote Direwolf".to_string())),
        )
        .await?;
    log::info!("Bound socket to {baofeng_address}");

    let serial_message = "Hello from EI4JKB-7 (VGC-NR76)".to_string();
    let mut serial_message_interval = tokio::time::interval(Duration::from_secs(5));

    let baofeng_message = "Hello from EI4JKB-4 (Baofeng)".to_string();
    let mut baofeng_message_interval = tokio::time::interval(Duration::from_secs(8));

    loop {
        tokio::select! {
            datagram = serial_socket.recvmsg() => {
                match datagram {
                    Ok(datagram) => print_datagram(&datagram),
                    Err(e) => log::warn!("VGC-NR76 socket recvmsg failed: {e}"),
                }
            }
            datagram = baofeng_socket.recvmsg() => {
                match datagram {
                    Ok(datagram) => print_datagram(&datagram),
                    Err(e) => log::warn!("Remote Direwolf socket recvmsg failed: {e}"),
                }
            }
            _ = serial_message_interval.tick() => {
                log::debug!("Sending message VGC-NR76 -> Baofeng");
                if let Err(e) = serial_socket
                    .sendto(baofeng_address.clone(), vec![], serial_message.clone().into_bytes())
                    .await
                {
                    log::warn!("Failed to send message: {e}");
                }
            }
            _ = baofeng_message_interval.tick() => {
                log::debug!("Sending message Baofeng -> VGC-NR76");
                if let Err(e) = baofeng_socket
                    .sendto(serial_address.clone(), vec![], baofeng_message.clone().into_bytes())
                    .await
                {
                    log::warn!("Failed to send message: {e}");
                }
            }
        }
    }
}
