use proto::{ClientMessage, ServerMessage, client_message::Body};
use tokio::sync::mpsc::Sender;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::{
    Address, Ax25Socket, Datagram, PortId, SocketType,
    dispatcher::{DispatcherCommand, DispatcherError},
    session::SessionError,
};

pub mod proto {
    tonic::include_proto!("uax25.v1");
}

pub struct Ax25IpcService {
    dispatcher_tx: Sender<DispatcherCommand>,
}

impl Ax25IpcService {
    pub fn new(dispatcher_tx: Sender<DispatcherCommand>) -> Self {
        Self { dispatcher_tx }
    }
}

#[tonic::async_trait]
impl proto::ax25_daemon_server::Ax25Daemon for Ax25IpcService {
    type SessionStream = ReceiverStream<Result<ServerMessage, Status>>;

    async fn session(
        &self,
        request: Request<Streaming<ClientMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let dispatcher_tx = self.dispatcher_tx.clone(); // handler's own copy
        let mut inbound = request.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(16);

        tokio::spawn(async move {
            let mut socket: Option<Ax25Socket> = None;
            while let Some(Ok(msg)) = inbound.next().await {
                match msg.body {
                    Some(Body::Socket(req)) => {
                        let (new_socket, response) =
                            handle_socket(&socket, req, &dispatcher_tx).await;
                        if new_socket.is_some() {
                            socket = new_socket;
                        }
                        respond(&tx, proto::server_message::Body::Socket(response)).await;
                    }
                    Some(Body::Bind(req)) => {
                        let response = match &socket {
                            Some(socket) => handle_bind(socket, req).await,
                            None => proto::BindResponse {
                                result: Some(no_socket_response(
                                    proto::bind_response::Result::Error,
                                )),
                            },
                        };
                        respond(&tx, proto::server_message::Body::Bind(response)).await;
                    }
                    Some(Body::Connect(req)) => {
                        let response = match &socket {
                            Some(socket) => handle_connect(socket, req).await,
                            None => proto::ConnectResponse {
                                result: Some(no_socket_response(
                                    proto::connect_response::Result::Error,
                                )),
                            },
                        };
                        respond(&tx, proto::server_message::Body::Connect(response)).await;
                    }
                    Some(Body::SendMsg(req)) => {
                        let response = match &socket {
                            Some(socket) => handle_sendmsg(socket, req).await,
                            None => proto::SendMsgResponse {
                                result: Some(no_socket_response(
                                    proto::send_msg_response::Result::Error,
                                )),
                            },
                        };
                        respond(&tx, proto::server_message::Body::SendMsg(response)).await;
                    }
                    Some(Body::SendTo(req)) => {
                        let response = match &socket {
                            Some(socket) => handle_sendto(socket, req).await,
                            None => proto::SendToResponse {
                                result: Some(no_socket_response(
                                    proto::send_to_response::Result::Error,
                                )),
                            },
                        };
                        respond(&tx, proto::server_message::Body::SendTo(response)).await;
                    }

                    Some(Body::RecvMsg(_)) => match socket.clone() {
                        Some(socket) => {
                            let tx = tx.clone();
                            tokio::spawn(async move {
                                let response = handle_recvmsg(&socket).await;
                                respond(&tx, proto::server_message::Body::RecvMsg(response)).await;
                            });
                        }
                        None => {
                            let response = proto::RecvMsgResponse {
                                result: Some(no_socket_response(
                                    proto::recv_msg_response::Result::Error,
                                )),
                            };
                            respond(&tx, proto::server_message::Body::RecvMsg(response)).await;
                        }
                    },
                    Some(Body::TryRecvMsg(_)) => {
                        let response = match &socket {
                            Some(socket) => handle_try_recvmsg(socket).await,
                            None => proto::TryRecvMsgResponse {
                                result: Some(no_socket_response(
                                    proto::try_recv_msg_response::Result::Error,
                                )),
                            },
                        };
                        respond(&tx, proto::server_message::Body::TryRecvMsg(response)).await;
                    }

                    Some(Body::Close(_)) => {
                        let response = match &socket {
                            Some(socket) => handle_close(socket).await,
                            None => proto::CloseResponse {
                                result: Some(no_socket_response(
                                    proto::close_response::Result::Error,
                                )),
                            },
                        };
                        respond(&tx, proto::server_message::Body::Close(response)).await;
                    }
                    None => {
                        // Either a client bug (sent an empty oneof) or a newer client using a
                        // request variant this build doesn't know about yet - protobuf can't
                        // tell the two apart on decode, so just skip it rather than tearing
                        // down the whole session over one unrecognized message.
                        log::warn!("Received ClientMessage with no recognized body; ignoring");
                    }
                }
            }
            // inbound stream ended (client closed it or disconnected)
            // we close the socket to deregister the session in the Dispatcher
            if let Some(socket) = socket {
                let _ = socket.close().await;
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

fn no_socket_response<T>(variant: fn(proto::Error) -> T) -> T {
    variant(proto::Error {
        code: proto::ErrorCode::SessionNotFound as i32,
        message: "must call Socket first".to_string(),
    })
}

async fn handle_socket(
    existing: &Option<Ax25Socket>,
    req: proto::SocketRequest,
    dispatcher_tx: &Sender<DispatcherCommand>,
) -> (Option<Ax25Socket>, proto::SocketResponse) {
    if existing.is_some() {
        return (
            None,
            proto::SocketResponse {
                result: Some(proto::socket_response::Result::Error(proto::Error {
                    code: proto::ErrorCode::SocketAlreadyCreated as i32,
                    message: "Socket already created for this session".to_string(),
                })),
            },
        );
    }
    let sock_type = match proto::SocketType::try_from(req.sock_type) {
        Ok(proto::SocketType::Datagram) => SocketType::Datagram,
        Ok(proto::SocketType::SeqPacket) => SocketType::SeqPacket,
        _ => SocketType::Datagram,
    };

    let Ok(pid) = u8::try_from(req.pid) else {
        return (
            None,
            proto::SocketResponse {
                result: Some(proto::socket_response::Result::Error(proto::Error {
                    code: proto::ErrorCode::InvalidArgument as i32,
                    message: format!("pid must be 0-255, got {}", req.pid),
                })),
            },
        );
    };

    let socket = Ax25Socket::new(sock_type, pid, dispatcher_tx.clone(), 100);
    (
        Some(socket),
        proto::SocketResponse {
            result: Some(proto::socket_response::Result::Ok(proto::Empty {})),
        },
    )
}

async fn handle_bind(socket: &Ax25Socket, req: proto::BindRequest) -> proto::BindResponse {
    match Address::try_from(req.address.as_str()) {
        Err(_) => proto::BindResponse {
            result: Some(proto::bind_response::Result::Error(proto::Error {
                code: proto::ErrorCode::InvalidAddress as i32,
                message: format!("invalid address: {}", req.address),
            })),
        },
        Ok(address) => {
            let port = req.port.map(PortId::new);
            match socket.bind(address, port).await {
                Ok(()) => proto::BindResponse {
                    result: Some(proto::bind_response::Result::Ok(proto::Empty {})),
                },
                Err(err) => proto::BindResponse {
                    result: Some(proto::bind_response::Result::Error(session_error_to_proto(
                        err,
                    ))),
                },
            }
        }
    }
}

async fn handle_connect(socket: &Ax25Socket, req: proto::ConnectRequest) -> proto::ConnectResponse {
    match Address::try_from(req.remote.as_ref()) {
        Err(_) => proto::ConnectResponse {
            result: Some(proto::connect_response::Result::Error(proto::Error {
                code: proto::ErrorCode::InvalidAddress as i32,
                message: format!("invalid address: {}", req.remote),
            })),
        },
        Ok(remote) => match parse_digipeaters(&req.digipeaters) {
            Err(err) => proto::ConnectResponse {
                result: Some(proto::connect_response::Result::Error(err)),
            },
            Ok(digipeaters) => match socket.connect(remote, digipeaters).await {
                Ok(()) => proto::ConnectResponse {
                    result: Some(proto::connect_response::Result::Ok(proto::Empty {})),
                },
                Err(err) => proto::ConnectResponse {
                    result: Some(proto::connect_response::Result::Error(
                        session_error_to_proto(err),
                    )),
                },
            },
        },
    }
}

async fn handle_sendmsg(socket: &Ax25Socket, req: proto::SendMsgRequest) -> proto::SendMsgResponse {
    match socket.sendmsg(req.data).await {
        Ok(()) => proto::SendMsgResponse {
            result: Some(proto::send_msg_response::Result::Ok(proto::Empty {})),
        },
        Err(err) => proto::SendMsgResponse {
            result: Some(proto::send_msg_response::Result::Error(
                session_error_to_proto(err),
            )),
        },
    }
}

async fn handle_sendto(socket: &Ax25Socket, req: proto::SendToRequest) -> proto::SendToResponse {
    match Address::try_from(req.dest.as_ref()) {
        Err(_) => proto::SendToResponse {
            result: Some(proto::send_to_response::Result::Error(proto::Error {
                code: proto::ErrorCode::InvalidAddress as i32,
                message: format!("invalid address: {}", req.dest),
            })),
        },
        Ok(dest) => match parse_digipeaters(&req.digipeaters) {
            Err(err) => proto::SendToResponse {
                result: Some(proto::send_to_response::Result::Error(err)),
            },
            Ok(digipeaters) => match socket.sendto(dest, digipeaters, req.data).await {
                Ok(()) => proto::SendToResponse {
                    result: Some(proto::send_to_response::Result::Ok(proto::Empty {})),
                },
                Err(err) => proto::SendToResponse {
                    result: Some(proto::send_to_response::Result::Error(
                        session_error_to_proto(err),
                    )),
                },
            },
        },
    }
}

async fn handle_recvmsg(socket: &Ax25Socket) -> proto::RecvMsgResponse {
    match socket.recvmsg().await {
        Ok(datagram) => proto::RecvMsgResponse {
            result: Some(proto::recv_msg_response::Result::Datagram(
                to_proto_datagram(datagram),
            )),
        },
        Err(err) => proto::RecvMsgResponse {
            result: Some(proto::recv_msg_response::Result::Error(
                session_error_to_proto(err),
            )),
        },
    }
}

async fn handle_try_recvmsg(socket: &Ax25Socket) -> proto::TryRecvMsgResponse {
    match socket.try_recvmsg().await {
        Ok(datagram) => proto::TryRecvMsgResponse {
            result: Some(proto::try_recv_msg_response::Result::Datagram(
                to_proto_datagram(datagram),
            )),
        },
        Err(SessionError::EmptyBuffer) => proto::TryRecvMsgResponse {
            result: Some(proto::try_recv_msg_response::Result::NoData(
                proto::Empty {},
            )),
        },
        Err(err) => proto::TryRecvMsgResponse {
            result: Some(proto::try_recv_msg_response::Result::Error(
                session_error_to_proto(err),
            )),
        },
    }
}

async fn handle_close(socket: &Ax25Socket) -> proto::CloseResponse {
    match socket.close().await {
        Ok(()) => proto::CloseResponse {
            result: Some(proto::close_response::Result::Ok(proto::Empty {})),
        },
        Err(err) => proto::CloseResponse {
            result: Some(proto::close_response::Result::Error(
                session_error_to_proto(err),
            )),
        },
    }
}

fn to_proto_datagram(datagram: Datagram) -> proto::Datagram {
    proto::Datagram {
        source: datagram.source.to_string(),
        destination: datagram.destination.to_string(),
        digipeaters: datagram
            .digipeaters
            .iter()
            .map(|d| proto::Digipeater {
                address: d.address.to_string(),
                has_repeated: d.has_repeated,
            })
            .collect(),
        port_id: datagram.port_id.to_string(),
        pid: datagram.pid.into(),
        payload: datagram.payload,
    }
}

fn parse_digipeaters(digipeaters: &[proto::Digipeater]) -> Result<Vec<Address>, proto::Error> {
    digipeaters
        .iter()
        .map(|digi| {
            Address::try_from(digi.address.as_ref()).map_err(|_| proto::Error {
                code: proto::ErrorCode::InvalidAddress as i32,
                message: format!("invalid digipeater address: {}", digi.address),
            })
        })
        .collect()
}

fn session_error_to_proto(err: SessionError) -> proto::Error {
    let code = match &err {
        SessionError::Dispatcher(DispatcherError::NoPortForAddress(_)) => {
            proto::ErrorCode::NoPortForAddress
        }
        SessionError::Dispatcher(DispatcherError::AmbiguousPort(_)) => {
            proto::ErrorCode::AmbiguousPort
        }
        SessionError::Dispatcher(DispatcherError::SessionNotFound(_)) => {
            proto::ErrorCode::SessionNotFound
        }
        SessionError::Dispatcher(DispatcherError::PortDown(_)) => proto::ErrorCode::PortDown,
        SessionError::Dispatcher(DispatcherError::PortBusy(_)) => proto::ErrorCode::PortBusy,
        SessionError::Dispatcher(DispatcherError::PortNotFound(_)) => {
            proto::ErrorCode::PortNotFound
        }
        SessionError::Dispatcher(DispatcherError::AddressInUse(_)) => {
            proto::ErrorCode::AddressInUse
        }
        SessionError::TooManyDigipeaters => proto::ErrorCode::TooManyDigipeaters,
        SessionError::SocketNotBound | SessionError::SocketClosed => {
            proto::ErrorCode::SessionNotFound
        }
        SessionError::RemoteNotSet => proto::ErrorCode::RemoteNotSet,
        // DispatcherError::PortRequired: unreachable via IPC - BindRequest.address is
        // required, so LocalAddress::Any is never constructed from it.
        // SessionError::{SessionGone, DispatcherGone}: an internal actor died, not a
        // client-correctable condition.
        _ => proto::ErrorCode::Internal,
    };
    proto::Error {
        code: code as i32,
        message: err.to_string(),
    }
}

async fn respond(tx: &Sender<Result<ServerMessage, Status>>, body: proto::server_message::Body) {
    let _ = tx.send(Ok(ServerMessage { body: Some(body) })).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatcher::{Ax25Dispatcher, PortStatus};
    use crate::model::{FrameType, UnnumberedFrame, UnnumberedType};
    use crate::{CommandResponse, Digipeater, Frame};

    fn spawn_dispatcher() -> Sender<DispatcherCommand> {
        let (to_dispatcher, dispatcher_rx) = tokio::sync::mpsc::channel(16);
        let mut dispatcher = Ax25Dispatcher::new(dispatcher_rx);
        tokio::spawn(async move {
            dispatcher.run().await;
        });
        to_dispatcher
    }

    fn test_socket(to_dispatcher: Sender<DispatcherCommand>) -> Ax25Socket {
        Ax25Socket::new(SocketType::Datagram, 0xF0, to_dispatcher, 16)
    }

    // Returns the port's Frame receiver - the caller must hold onto it for
    // the test's duration. If it's dropped, port_tx.try_send() in FrameOut
    // starts failing with TrySendError::Closed, surfacing as PortDown even
    // when the port's status is actually Up.
    async fn register_port(
        to_dispatcher: &Sender<DispatcherCommand>,
        port_id: &str,
        address: &str,
    ) -> tokio::sync::mpsc::Receiver<Frame> {
        let (port_tx, port_rx) = tokio::sync::mpsc::channel(1);
        to_dispatcher
            .send(DispatcherCommand::RegisterPort {
                port_id: PortId::new(port_id.to_string()),
                address: Address::try_from(address).unwrap(),
                paclen: 255,
                window: 7,
                port_tx,
            })
            .await
            .unwrap();
        port_rx
    }

    async fn mark_port_up(to_dispatcher: &Sender<DispatcherCommand>, port_id: &str) {
        to_dispatcher
            .send(DispatcherCommand::PortStatus {
                port_id: PortId::new(port_id.to_string()),
                status: PortStatus::Up,
            })
            .await
            .unwrap();
    }

    fn ui_frame(
        source: Address,
        destination: Address,
        digipeaters: Vec<Digipeater>,
        payload: &[u8],
    ) -> Frame {
        Frame {
            source,
            destination,
            repeaters: digipeaters,
            command_response: CommandResponse::Command,
            poll_final: true,
            frame: FrameType::Unnumbered(UnnumberedFrame {
                kind: UnnumberedType::Ui {
                    pid: 0xF0,
                    payload: payload.to_vec(),
                },
            }),
        }
    }

    async fn frame_in(to_dispatcher: &Sender<DispatcherCommand>, frame: Frame, port_id: &str) {
        to_dispatcher
            .send(DispatcherCommand::FrameIn {
                frame,
                port_id: PortId::new(port_id.to_string()),
            })
            .await
            .unwrap();
    }

    /// Lets a concurrently spawned task make progress to its next await
    /// point without a real time-based sleep. Mirrors tests/session.rs's
    /// helper of the same name.
    async fn yield_a_bit() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn test_handle_bind_with_no_port_registered() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher);

        let req = proto::BindRequest {
            address: "EI4JKB-0".to_string(),
            port: None,
        };

        let res = handle_bind(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::bind_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::NoPortForAddress as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_bind_with_invalid_address() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher);

        // The address is invalid, 15 is the highest SSID
        let req = proto::BindRequest {
            address: "EI4JKB-17".to_string(),
            port: None,
        };

        let res = handle_bind(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::bind_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::InvalidAddress as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_bind_with_valid_address_matching_port() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;

        let req = proto::BindRequest {
            address: "EI4JKB-0".to_string(),
            port: None,
        };

        let res = handle_bind(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));
    }

    #[tokio::test]
    async fn test_handle_connect_with_invalid_address() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let req = proto::ConnectRequest {
            remote: "EI4JKB-17".to_string(),
            digipeaters: vec![],
        };

        let res = handle_connect(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::connect_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::InvalidAddress as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_connect_with_unbound_socket() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let req = proto::ConnectRequest {
            remote: "EI4JKB-1".to_string(),
            digipeaters: vec![],
        };

        let res = handle_connect(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::connect_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::SessionNotFound as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_connect_with_invalid_digipeater_address() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let req = proto::ConnectRequest {
            remote: "EI4JKB-1".to_string(),
            digipeaters: vec![proto::Digipeater {
                address: "EI4JKB-16".to_string(),
                has_repeated: false,
            }],
        };

        let res = handle_connect(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::connect_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::InvalidAddress as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_connect_with_too_many_digipeaters() {
        let to_dispatcher = spawn_dispatcher();
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        let socket = test_socket(to_dispatcher);

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let digipeaters = (0..9)
            .map(|i| proto::Digipeater {
                address: format!("DIGI{i}-0"),
                has_repeated: false,
            })
            .collect();

        let req = proto::ConnectRequest {
            remote: "EI4JKB-1".to_string(),
            digipeaters,
        };

        let res = handle_connect(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::connect_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::TooManyDigipeaters as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_connect_with_valid_addresses_in_bound_socket() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        let req = proto::BindRequest {
            address: "EI4JKB-0".to_string(),
            port: None,
        };
        let _ = handle_bind(&socket, req).await;

        let req = proto::ConnectRequest {
            remote: "EI4JKB-1".to_string(),
            digipeaters: vec![proto::Digipeater {
                address: "EI4JKB-2".to_string(),
                has_repeated: false,
            }],
        };
        let res = handle_connect(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::connect_response::Result::Ok(proto::Empty {}))
        ));
    }

    #[tokio::test]
    async fn test_handle_connect_address_in_use() {
        let to_dispatcher = spawn_dispatcher();
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;

        // Currently with Datagram sockets the remote address defaults
        // to Any, so we cannot bind the same address multiple time,
        // as they will inmediately conflict due to having the same
        // remote. SeqPacket sockets allows to have multiple sockets
        // bound to the same local address, we just need the remote
        // addresses to be different.
        let socket1 = Ax25Socket::new(SocketType::SeqPacket, 0xF0, to_dispatcher.clone(), 16);
        let socket2 = Ax25Socket::new(SocketType::SeqPacket, 0xF0, to_dispatcher, 16);

        for socket in [&socket1, &socket2] {
            let bind_res = handle_bind(
                socket,
                proto::BindRequest {
                    address: "EI4JKB-0".to_string(),
                    port: None,
                },
            )
            .await;
            assert!(matches!(
                bind_res.result,
                Some(proto::bind_response::Result::Ok(_))
            ));
        }

        let connect1 = handle_connect(
            &socket1,
            proto::ConnectRequest {
                remote: "EI4JKB-1".to_string(),
                digipeaters: vec![],
            },
        )
        .await;
        assert!(matches!(
            connect1.result,
            Some(proto::connect_response::Result::Ok(_))
        ));

        let connect2 = handle_connect(
            &socket2,
            proto::ConnectRequest {
                remote: "EI4JKB-1".to_string(),
                digipeaters: vec![],
            },
        )
        .await;
        assert!(matches!(
            connect2.result,
            Some(proto::connect_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::AddressInUse as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendmsg_with_unbound_socket() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let req = proto::SendMsgRequest { data: vec![] };

        let res = handle_sendmsg(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_msg_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::SessionNotFound as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendmsg_without_remote() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        let req = proto::BindRequest {
            address: "EI4JKB-0".to_string(),
            port: None,
        };
        let _ = handle_bind(&socket, req).await;

        let req = proto::SendMsgRequest { data: vec![] };
        let res = handle_sendmsg(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_msg_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::RemoteNotSet as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendmsg_with_port_down() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        let req = proto::BindRequest {
            address: "EI4JKB-0".to_string(),
            port: None,
        };
        let _ = handle_bind(&socket, req).await;

        let _ = handle_connect(
            &socket,
            proto::ConnectRequest {
                remote: "EI4JKB-1".to_string(),
                digipeaters: vec![],
            },
        )
        .await;
        let req = proto::SendMsgRequest { data: vec![] };
        let res = handle_sendmsg(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_msg_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::PortDown as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendmsg_succeeds() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        mark_port_up(&to_dispatcher, "test-port").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let connect_res = handle_connect(
            &socket,
            proto::ConnectRequest {
                remote: "EI4JKB-1".to_string(),
                digipeaters: vec![],
            },
        )
        .await;
        assert!(matches!(
            connect_res.result,
            Some(proto::connect_response::Result::Ok(proto::Empty {}))
        ));

        let req = proto::SendMsgRequest {
            data: b"hello".to_vec(),
        };
        let res = handle_sendmsg(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_msg_response::Result::Ok(proto::Empty {}))
        ));
    }

    #[tokio::test]
    async fn test_handle_sendmsg_with_port_busy() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        mark_port_up(&to_dispatcher, "test-port").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let connect_res = handle_connect(
            &socket,
            proto::ConnectRequest {
                remote: "EI4JKB-1".to_string(),
                digipeaters: vec![],
            },
        )
        .await;
        assert!(matches!(
            connect_res.result,
            Some(proto::connect_response::Result::Ok(proto::Empty {}))
        ));

        // The port's channel has capacity 1 and _port_rx is never drained,
        // so the first send fills it and the second one finds it full.
        let first = handle_sendmsg(
            &socket,
            proto::SendMsgRequest {
                data: b"first".to_vec(),
            },
        )
        .await;
        assert!(matches!(
            first.result,
            Some(proto::send_msg_response::Result::Ok(proto::Empty {}))
        ));

        let second = handle_sendmsg(
            &socket,
            proto::SendMsgRequest {
                data: b"second".to_vec(),
            },
        )
        .await;
        assert!(matches!(
            second.result,
            Some(proto::send_msg_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::PortBusy as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendto_with_unbound_socket() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let req = proto::SendToRequest {
            dest: "EI4JKB-1".to_string(),
            digipeaters: vec![],
            data: vec![],
        };

        let res = handle_sendto(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_to_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::SessionNotFound as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendto_with_invalid_address() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());

        let req = proto::SendToRequest {
            dest: "EI4JKB-17".to_string(),
            digipeaters: vec![],
            data: vec![],
        };

        let res = handle_sendto(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_to_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::InvalidAddress as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_sendto_success_while_not_connected() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        mark_port_up(&to_dispatcher, "test-port").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let req = proto::SendToRequest {
            dest: "EI4JKB-1".to_string(),
            digipeaters: vec![],
            data: vec![],
        };

        let res = handle_sendto(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_to_response::Result::Ok(proto::Empty {}))
        ));
    }

    #[tokio::test]
    async fn test_handle_sendto_success_while_connected() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        mark_port_up(&to_dispatcher, "test-port").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let connect_res = handle_connect(
            &socket,
            proto::ConnectRequest {
                remote: "EI4JKB-1".to_string(),
                digipeaters: vec![],
            },
        )
        .await;
        assert!(matches!(
            connect_res.result,
            Some(proto::connect_response::Result::Ok(proto::Empty {}))
        ));

        // sendto() is independent of connect() - this just confirms it's
        // still wired to succeed on an already-connected socket. Whether
        // the connected remote survives an interleaved sendto() is a
        // behavioral guarantee of Ax25Session, covered separately in
        // tests/session.rs::test_sendto_does_not_disturb_the_connected_remote.
        let req = proto::SendToRequest {
            dest: "EI4JKB-9".to_string(),
            digipeaters: vec![],
            data: vec![],
        };

        let res = handle_sendto(&socket, req).await;

        assert!(matches!(
            res.result,
            Some(proto::send_to_response::Result::Ok(proto::Empty {}))
        ));
    }

    #[tokio::test]
    async fn test_handle_recvmsg_maps_datagram_fields() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        mark_port_up(&to_dispatcher, "test-port").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let source = Address::try_from("N0CALL-1").unwrap();
        let destination = Address::try_from("EI4JKB-0").unwrap();
        let digi = Digipeater {
            address: Address::try_from("DIGI1-1").unwrap(),
            has_repeated: true,
        };
        let frame = ui_frame(source, destination, vec![digi], b"hello");

        // recvmsg() blocks until a frame is available and registers as a
        // pending reader either way, so sending the frame before awaiting
        // it (rather than after) doesn't race - unlike try_recvmsg().
        frame_in(&to_dispatcher, frame, "test-port").await;

        let res = handle_recvmsg(&socket).await;

        assert!(matches!(
            res.result,
            Some(proto::recv_msg_response::Result::Datagram(ref d))
                if d.source == "N0CALL-1"
                    && d.destination == "EI4JKB-0"
                    && d.port_id == "test-port"
                    && d.pid == 0xF0
                    && d.payload == b"hello"
                    && d.digipeaters.len() == 1
                    && d.digipeaters[0].address == "DIGI1-1"
                    && d.digipeaters[0].has_repeated
        ));
    }

    #[tokio::test]
    async fn test_handle_try_recvmsg_with_no_data() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher);

        let res = handle_try_recvmsg(&socket).await;

        assert!(matches!(
            res.result,
            Some(proto::try_recv_msg_response::Result::NoData(
                proto::Empty {}
            ))
        ));
    }

    #[tokio::test]
    async fn test_handle_try_recvmsg_with_buffered_datagram() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;
        mark_port_up(&to_dispatcher, "test-port").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let source = Address::try_from("N0CALL-1").unwrap();
        let destination = Address::try_from("EI4JKB-0").unwrap();
        let frame = ui_frame(source, destination, vec![], b"hi");
        frame_in(&to_dispatcher, frame, "test-port").await;

        // Unlike recvmsg(), try_recvmsg() doesn't block - it has to find
        // the datagram already buffered, so give it a chance to actually
        // land in rx_buffer first.
        yield_a_bit().await;

        let res = handle_try_recvmsg(&socket).await;

        assert!(matches!(
            res.result,
            Some(proto::try_recv_msg_response::Result::Datagram(ref d)) if d.payload == b"hi"
        ));
    }

    #[tokio::test]
    async fn test_handle_close_with_unbound_socket() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher);

        let res = handle_close(&socket).await;

        assert!(matches!(
            res.result,
            Some(proto::close_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::SessionNotFound as i32
        ));
    }

    #[tokio::test]
    async fn test_handle_close_succeeds() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let res = handle_close(&socket).await;

        assert!(matches!(
            res.result,
            Some(proto::close_response::Result::Ok(proto::Empty {}))
        ));
    }

    #[tokio::test]
    async fn test_handle_close_wakes_a_pending_recvmsg() {
        let to_dispatcher = spawn_dispatcher();
        let socket = test_socket(to_dispatcher.clone());
        let _port_rx = register_port(&to_dispatcher, "test-port", "EI4JKB-0").await;

        let bind_res = handle_bind(
            &socket,
            proto::BindRequest {
                address: "EI4JKB-0".to_string(),
                port: None,
            },
        )
        .await;
        assert!(matches!(
            bind_res.result,
            Some(proto::bind_response::Result::Ok(proto::Empty {}))
        ));

        let recv_socket = socket.clone();
        let recv_task = tokio::spawn(async move { handle_recvmsg(&recv_socket).await });

        // Give the recvmsg() call a chance to register as a pending reader
        // before close() runs - this is the exact spawn-then-close
        // interaction the IPC session() loop relies on.
        yield_a_bit().await;

        let close_res = handle_close(&socket).await;
        assert!(matches!(
            close_res.result,
            Some(proto::close_response::Result::Ok(proto::Empty {}))
        ));

        let recv_res = recv_task.await.unwrap();
        assert!(matches!(
            recv_res.result,
            Some(proto::recv_msg_response::Result::Error(proto::Error { code, .. }))
                if code == proto::ErrorCode::SessionNotFound as i32
        ));
    }
}
