use std::time::Duration;

use clap::Parser;
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;
use uax25::ipc::proto::{self, ax25_daemon_client::Ax25DaemonClient};

const SOCKET_PATH: &str = "/run/uax25d.sock";

#[derive(Parser)]
struct Args {
    /// This station's callsign-SSID, e.g. EI4JKB-7
    address: String,

    /// Callsign-SSID to send messages to
    remote: String,

    /// Port name to bind to, only needed if the address is attached to multiple ports
    #[arg(long)]
    port: Option<String>,

    /// Seconds between messages
    #[arg(long, default_value_t = 5)]
    interval: u64,

    /// Message text to send
    #[arg(long, default_value = "hello")]
    message: String,
}

fn print_reply(label: &str, body: Option<proto::server_message::Body>) {
    println!("{label}: {body:?}");
}

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let args = Args::parse();

    let channel = Endpoint::try_from("http://[::]:50051")? // dummy URI, the connector below ignores it
        .connect_with_connector(service_fn(|_: Uri| async {
            let stream = UnixStream::connect(SOCKET_PATH).await?;
            Ok::<_, std::io::Error>(TokioIo::new(stream))
        }))
        .await?;

    let mut client = Ax25DaemonClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let response = client.session(ReceiverStream::new(rx)).await?;
    let mut inbound = response.into_inner();

    tx.send(proto::ClientMessage {
        body: Some(proto::client_message::Body::Socket(proto::SocketRequest {
            sock_type: proto::SocketType::Datagram as i32,
            pid: 0xF0,
        })),
    })
    .await?;
    print_reply("Socket", inbound.message().await?.and_then(|m| m.body));

    tx.send(proto::ClientMessage {
        body: Some(proto::client_message::Body::Bind(proto::BindRequest {
            address: args.address.clone(),
            port: args.port.clone(),
        })),
    })
    .await?;
    print_reply("Bind", inbound.message().await?.and_then(|m| m.body));

    tx.send(proto::ClientMessage {
        body: Some(proto::client_message::Body::RecvMsg(
            proto::RecvMsgRequest {},
        )),
    })
    .await?;

    let mut interval = tokio::time::interval(Duration::from_secs(args.interval));
    loop {
        tokio::select! {
            _ = interval.tick() => {
                tx.send(proto::ClientMessage {
                    body: Some(proto::client_message::Body::SendTo(proto::SendToRequest {
                        dest: args.remote.clone(),
                        digipeaters: vec![],
                        data: args.message.clone().into_bytes(),
                    })),
                })
                .await?;
            }
            msg = inbound.message() => {
                match msg?.and_then(|m| m.body) {
                    Some(proto::server_message::Body::RecvMsg(resp)) => {
                        match resp.result {
                            Some(proto::recv_msg_response::Result::Datagram(d)) => {
                                println!(
                                    "{} --> {}: {}",
                                    d.source,
                                    d.destination,
                                    String::from_utf8_lossy(&d.payload)
                                );
                            }
                            other => println!("RecvMsg: {other:?}"),
                        }
                        // re-arm: the daemon doesn't push further datagrams
                        // until another RecvMsg request is sent.
                        tx.send(proto::ClientMessage {
                            body: Some(proto::client_message::Body::RecvMsg(
                                proto::RecvMsgRequest {},
                            )),
                        })
                        .await?;
                    }
                    other => print_reply("other", other),
                }
            }
        }
    }
}
