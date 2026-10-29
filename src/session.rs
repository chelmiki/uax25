use std::collections::VecDeque;

use crate::{
    Address, CommandResponse, Digipeater, Frame, PortId, SocketType,
    dispatcher::{DispatcherCommand, DispatcherError, LocalAddress, SessionId},
    model::{FrameType::Unnumbered, UnnumberedFrame, UnnumberedType},
};

use tokio::sync::oneshot;

const RX_BUF_SIZE: usize = 100;
const MAX_DIGIS: usize = 8;

type Result<T> = std::result::Result<T, SessionError>;

fn to_repeaters(digipeaters: &[Address]) -> Vec<Digipeater> {
    digipeaters
        .iter()
        .map(|address| Digipeater {
            address: address.clone(),
            has_repeated: false,
        })
        .collect()
}

#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum SessionError {
    #[error("no data in buffer")]
    EmptyBuffer,
    #[error("must bind() first")]
    SocketNotBound,
    #[error("socket is closed")]
    SocketClosed,
    #[error("must connect() to set a remote address")]
    RemoteNotSet,
    #[error("too many digipeaters (max 8)")]
    TooManyDigipeaters,
    #[error("session task is no longer running")]
    SessionGone,
    #[error("dispatcher is no longer running")]
    DispatcherGone,
    #[error(transparent)]
    Dispatcher(#[from] DispatcherError),
}

#[derive(Debug, Eq, PartialEq, Clone)]
pub struct Datagram {
    pub source: Address,
    pub destination: Address,
    pub port_id: PortId,
    pub pid: u8, // AX.25 protocol identifier
    pub payload: Vec<u8>,
    pub digipeaters: Vec<Digipeater>,
}

struct BoundState {
    session_id: SessionId,
    local: Address,
    remote: Option<Remote>,
}

struct Remote {
    address: Address,
    digipeaters: Vec<Address>,
}

pub enum SessionEvent {
    FrameIn {
        frame: Frame,
        port_id: PortId,
    },
    Bind {
        address: Address,
        port: Option<PortId>,
        resp: oneshot::Sender<Result<()>>,
    },
    Connect {
        remote: Address,
        digipeaters: Vec<Address>,
        resp: oneshot::Sender<Result<()>>,
    },
    SendMsg {
        data: Vec<u8>,
        resp: oneshot::Sender<Result<()>>,
    },
    SendTo {
        dest: Address,
        digipeaters: Vec<Address>,
        data: Vec<u8>,
        resp: oneshot::Sender<Result<()>>,
    },
    RecvMsg {
        resp: oneshot::Sender<Result<Datagram>>,
    },
    TryRecvMsg {
        resp: oneshot::Sender<Result<Datagram>>,
    },
    Close {
        resp: oneshot::Sender<Result<()>>,
    },
}

pub struct Ax25Socket {
    event_tx: tokio::sync::mpsc::Sender<SessionEvent>,
    _join: tokio::task::JoinHandle<()>,
}

impl Ax25Socket {
    pub fn new(
        sock_type: SocketType,
        pid: u8,
        dispatcher_tx: tokio::sync::mpsc::Sender<DispatcherCommand>,
        buffer: usize,
    ) -> Self {
        let (event_tx, event_rx) = tokio::sync::mpsc::channel(buffer);
        let mut socket = Ax25Session::new(
            event_rx,
            event_tx.clone(),
            dispatcher_tx,
            sock_type,
            pid,
            RX_BUF_SIZE,
        );
        let join = tokio::spawn(async move { socket.run().await });
        Self {
            event_tx,
            _join: join,
        }
    }

    pub async fn bind(&self, address: Address, port: Option<PortId>) -> Result<()> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::Bind {
                address,
                port,
                resp,
            })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }

    pub async fn connect(&self, remote: Address, digipeaters: Vec<Address>) -> Result<()> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::Connect {
                remote,
                digipeaters,
                resp,
            })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }

    pub async fn sendmsg(&self, data: Vec<u8>) -> Result<()> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::SendMsg { data, resp })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }

    pub async fn sendto(
        &self,
        dest: Address,
        digipeaters: Vec<Address>,
        data: Vec<u8>,
    ) -> Result<()> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::SendTo {
                dest,
                digipeaters,
                data,
                resp,
            })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }

    pub async fn recvmsg(&self) -> Result<Datagram> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::RecvMsg { resp })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }

    pub async fn try_recvmsg(&self) -> Result<Datagram> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::TryRecvMsg { resp })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }

    pub async fn close(&self) -> Result<()> {
        let (resp, resp_rx) = tokio::sync::oneshot::channel();
        self.event_tx
            .send(SessionEvent::Close { resp })
            .await
            .map_err(|_| SessionError::SessionGone)?;
        resp_rx.await.map_err(|_| SessionError::SessionGone)?
    }
}

struct Ax25Session {
    event_rx: tokio::sync::mpsc::Receiver<SessionEvent>,
    event_tx: tokio::sync::mpsc::Sender<SessionEvent>,
    to_dispatcher: tokio::sync::mpsc::Sender<DispatcherCommand>,
    sock_type: SocketType,
    pid: u8,
    bound: Option<BoundState>,
    rx_buffer: VecDeque<Datagram>,
    rx_buffer_max: usize,
    pending_reads: VecDeque<oneshot::Sender<Result<Datagram>>>,
}

impl Ax25Session {
    fn new(
        event_rx: tokio::sync::mpsc::Receiver<SessionEvent>,
        event_tx: tokio::sync::mpsc::Sender<SessionEvent>,
        to_dispatcher: tokio::sync::mpsc::Sender<DispatcherCommand>,
        sock_type: SocketType,
        pid: u8,
        rx_buffer_max: usize,
    ) -> Self {
        Self {
            event_rx,
            event_tx,
            to_dispatcher,
            sock_type,
            pid,
            bound: None,
            rx_buffer: VecDeque::new(),
            rx_buffer_max,
            pending_reads: VecDeque::new(),
        }
    }

    fn respond<T>(resp: oneshot::Sender<Result<T>>, result: Result<T>) -> bool {
        let dispatcher_gone = matches!(result, Err(SessionError::DispatcherGone));
        let _ = resp.send(result);
        dispatcher_gone
    }

    async fn run(&mut self) {
        while let Some(event) = self.event_rx.recv().await {
            let dispatcher_gone = match event {
                SessionEvent::Connect {
                    remote,
                    digipeaters,
                    resp,
                } => Self::respond(resp, self.process_connect(remote, digipeaters).await),
                SessionEvent::Bind {
                    address,
                    port,
                    resp,
                } => Self::respond(resp, self.process_bind(address, port).await),
                SessionEvent::SendMsg { data, resp } => {
                    Self::respond(resp, self.process_sendmsg(data).await)
                }
                SessionEvent::SendTo {
                    dest,
                    digipeaters,
                    data,
                    resp,
                } => Self::respond(resp, self.process_sendto(dest, digipeaters, data).await),
                SessionEvent::Close { resp } => Self::respond(resp, self.process_close().await),

                SessionEvent::RecvMsg { resp } => {
                    if let Some(datagram) = self.rx_buffer.pop_front() {
                        let _ = resp.send(Ok(datagram));
                    } else {
                        self.pending_reads.push_back(resp);
                    }
                    false
                }
                SessionEvent::TryRecvMsg { resp } => {
                    let result = match self.rx_buffer.pop_front() {
                        Some(datagram) => Ok(datagram),
                        None => Err(SessionError::EmptyBuffer),
                    };
                    let _ = resp.send(result);
                    false
                }
                SessionEvent::FrameIn { frame, port_id } => {
                    self.process_frame_in(frame, port_id);
                    false
                }
            };

            if dispatcher_gone {
                log::error!("Dispatcher gone, shutting down session actor");
                break;
            }
        }
    }

    fn deliver_or_buffer(&mut self, datagram: Datagram) -> Option<Datagram> {
        let mut payload = Ok(datagram);
        while let Some(resp) = self.pending_reads.pop_front() {
            match resp.send(payload) {
                Ok(()) => return None,
                Err(returned) => payload = returned,
            }
        }
        payload.ok()
    }

    fn process_frame_in(&mut self, frame: Frame, port_id: PortId) {
        match frame.frame {
            Unnumbered(UnnumberedFrame {
                kind: UnnumberedType::Ui { pid, payload },
            }) => {
                let datagram = Datagram {
                    source: frame.source,
                    destination: frame.destination,
                    port_id,
                    pid,
                    payload,
                    digipeaters: frame.repeaters,
                };

                if let Some(datagram) = self.deliver_or_buffer(datagram) {
                    if self.rx_buffer.len() < self.rx_buffer_max {
                        self.rx_buffer.push_back(datagram)
                    } else {
                        log::warn!("Rx buffer full for session. Dropping frame")
                    }
                }
            }
            _ => log::warn!("no data frame"),
        }
    }

    async fn process_bind(&mut self, address: Address, port: Option<PortId>) -> Result<()> {
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        let local_addr = LocalAddress::Some(address.clone());
        self.to_dispatcher
            .send(DispatcherCommand::RegisterSession {
                local: local_addr,
                port,
                socket_type: self.sock_type.clone(),
                session_tx: self.event_tx.clone(),
                resp: resp_tx,
            })
            .await
            .map_err(|_| SessionError::DispatcherGone)?;

        let session_id = resp_rx.await.map_err(|_| SessionError::DispatcherGone)??;

        self.bound = Some(BoundState {
            session_id,
            local: address,
            remote: None,
        });
        Ok(())
    }

    /// Currently supported only for SockedType::Datagram. For this
    /// type of socket `connect` simply sets the remote address (and its
    /// digipeater path, used by subsequent `sendmsg` calls) in the
    /// dispatcher. To support SocketType::Seqpacket, additionally it
    /// will need to send SABM frame and handle possible
    /// retransmissions until the session is considered connected.
    async fn process_connect(&mut self, address: Address, digipeaters: Vec<Address>) -> Result<()> {
        if digipeaters.len() > MAX_DIGIS {
            return Err(SessionError::TooManyDigipeaters);
        }

        let bound_state = self.bound.as_mut().ok_or(SessionError::SocketNotBound)?;

        bound_state.remote = Some(Remote {
            address: address.clone(),
            digipeaters,
        });

        let (resp, resp_rx) = tokio::sync::oneshot::channel();

        self.to_dispatcher
            .send(DispatcherCommand::SetRemote {
                session_id: bound_state.session_id,
                remote: address,
                resp,
            })
            .await
            .map_err(|_| SessionError::DispatcherGone)?;

        resp_rx.await.map_err(|_| SessionError::DispatcherGone)??;
        Ok(())
    }

    /// Currently sends an Unnumbered UI frame. This works currently
    /// only for SocketType::Datagram sockets. SocketType::Seqpack
    /// sockets are connection oriented and they will require sending
    /// an Information Frame instead and tracking sequence numbers,
    /// acknoledgements and retransmissions. The application must call
    /// `connect` before being able to call `sendmsg` so the remote
    /// address is set (this applies to both types of sockets)
    async fn process_sendmsg(&mut self, data: Vec<u8>) -> Result<()> {
        let bound_state = self.bound.as_ref().ok_or(SessionError::SocketNotBound)?;
        let remote = bound_state
            .remote
            .as_ref()
            .ok_or(SessionError::RemoteNotSet)?;

        let frame = Frame {
            source: bound_state.local.clone(),
            destination: remote.address.clone(),
            repeaters: to_repeaters(&remote.digipeaters),
            command_response: CommandResponse::Command,
            poll_final: true,
            frame: Unnumbered(UnnumberedFrame {
                kind: UnnumberedType::Ui {
                    pid: self.pid,
                    payload: data,
                },
            }),
        };

        let (resp, resp_rx) = tokio::sync::oneshot::channel();

        self.to_dispatcher
            .send(DispatcherCommand::FrameOut {
                frame,
                session_id: bound_state.session_id,
                resp,
            })
            .await
            .map_err(|_| SessionError::DispatcherGone)?;

        resp_rx.await.map_err(|_| SessionError::DispatcherGone)??;
        Ok(())
    }

    /// Sends an Unnumbered UI frame to the dest Address. This works
    /// only for SocketType::Datagram sockets. SocketType::Seqpack
    /// sockets are connection oriented and the destination address is
    /// part of the socket, they use `sendmsg` instead.
    async fn process_sendto(
        &mut self,
        dest: Address,
        digipeaters: Vec<Address>,
        data: Vec<u8>,
    ) -> Result<()> {
        if digipeaters.len() > MAX_DIGIS {
            return Err(SessionError::TooManyDigipeaters);
        }

        let bound_state = self.bound.as_ref().ok_or(SessionError::SocketNotBound)?;

        let frame = Frame {
            source: bound_state.local.clone(),
            destination: dest,
            repeaters: to_repeaters(&digipeaters),
            command_response: CommandResponse::Command,
            poll_final: true,
            frame: Unnumbered(UnnumberedFrame {
                kind: UnnumberedType::Ui {
                    pid: self.pid,
                    payload: data,
                },
            }),
        };

        let (resp, resp_rx) = tokio::sync::oneshot::channel();

        self.to_dispatcher
            .send(DispatcherCommand::FrameOut {
                frame,
                session_id: bound_state.session_id,
                resp,
            })
            .await
            .map_err(|_| SessionError::DispatcherGone)?;

        resp_rx.await.map_err(|_| SessionError::DispatcherGone)??;
        Ok(())
    }

    async fn process_close(&mut self) -> Result<()> {
        let session_id = self
            .bound
            .as_ref()
            .ok_or(SessionError::SocketNotBound)?
            .session_id;

        self.to_dispatcher
            .send(DispatcherCommand::DeregisterSession { session_id })
            .await
            .map_err(|_| SessionError::DispatcherGone)?;

        self.bound = None;

        while let Some(resp) = self.pending_reads.pop_front() {
            let _ = resp.send(Err(SessionError::SocketClosed));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_session() -> Ax25Session {
        let (event_tx, event_rx) = tokio::sync::mpsc::channel(10);
        let (to_dispatcher, _dispatcher_rx) = tokio::sync::mpsc::channel(10);
        Ax25Session::new(
            event_rx,
            event_tx,
            to_dispatcher,
            SocketType::Datagram,
            1,
            10,
        )
    }

    fn test_datagram(payload: &str) -> Datagram {
        Datagram {
            source: Address::try_from("N0CALL-1").unwrap(),
            destination: Address::try_from("EI4JKB-7").unwrap(),
            port_id: PortId::new("test_port".to_string()),
            pid: 0xF0,
            payload: payload.as_bytes().to_vec(),
            digipeaters: vec![],
        }
    }

    #[test]
    fn to_repeaters_maps_addresses_with_has_repeated_false() {
        let digis = vec![
            Address::try_from("DIGI1-1").unwrap(),
            Address::try_from("DIGI2-2").unwrap(),
        ];

        assert_eq!(
            to_repeaters(&digis),
            vec![
                Digipeater {
                    address: digis[0].clone(),
                    has_repeated: false,
                },
                Digipeater {
                    address: digis[1].clone(),
                    has_repeated: false,
                },
            ]
        );
    }

    #[test]
    fn to_repeaters_empty_input_gives_empty_output() {
        assert_eq!(to_repeaters(&[]), Vec::new());
    }

    #[test]
    fn deliver_or_buffer_returns_datagram_when_no_pending_reads() {
        let mut session = test_session();
        let datagram = test_datagram("hi");
        let payload = datagram.payload.clone();

        let returned = session.deliver_or_buffer(datagram);

        assert_eq!(returned.unwrap().payload, payload);
        assert!(session.pending_reads.is_empty());
    }

    #[test]
    fn deliver_or_buffer_delivers_to_the_oldest_pending_reader() {
        let mut session = test_session();
        let (resp1, mut resp1_rx) = oneshot::channel();
        let (resp2, mut resp2_rx) = oneshot::channel();
        session.pending_reads.push_back(resp1);
        session.pending_reads.push_back(resp2);

        let datagram = test_datagram("hi");
        let payload = datagram.payload.clone();
        let returned = session.deliver_or_buffer(datagram);

        assert!(returned.is_none());
        assert_eq!(resp1_rx.try_recv().unwrap().unwrap().payload, payload);
        assert!(matches!(
            resp2_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(session.pending_reads.len(), 1);
    }

    #[test]
    fn deliver_or_buffer_skips_a_reader_whose_receiver_was_dropped() {
        let mut session = test_session();
        let (resp1, resp1_rx) = oneshot::channel();
        let (resp2, mut resp2_rx) = oneshot::channel();
        drop(resp1_rx); // simulates a client that timed out and gave up
        session.pending_reads.push_back(resp1);
        session.pending_reads.push_back(resp2);

        let datagram = test_datagram("hi");
        let payload = datagram.payload.clone();
        let returned = session.deliver_or_buffer(datagram);

        assert!(returned.is_none());
        assert_eq!(resp2_rx.try_recv().unwrap().unwrap().payload, payload);
        assert!(session.pending_reads.is_empty());
    }

    #[test]
    fn deliver_or_buffer_returns_datagram_when_all_pending_readers_gone() {
        let mut session = test_session();
        let (resp1, resp1_rx) = oneshot::channel();
        drop(resp1_rx); // simulates a client that timed out and gave up
        session.pending_reads.push_back(resp1);

        let datagram = test_datagram("hi");
        let payload = datagram.payload.clone();
        let returned = session.deliver_or_buffer(datagram);

        assert_eq!(returned.unwrap().payload, payload);
        assert!(session.pending_reads.is_empty());
    }
}
