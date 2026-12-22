use std::sync::Arc;

use tokio::sync::mpsc;
use uax25::dispatcher::{Ax25Dispatcher, DispatcherCommand, PortStatus};
use uax25::model::{FrameType, UnnumberedFrame, UnnumberedType};
use uax25::session::SessionError;
use uax25::{Address, Ax25Socket, CommandResponse, Frame, PortId, SocketType};

const PID_NO_LAYER_3: u8 = 0xF0;

struct TestDispatcher {
    to_dispatcher: mpsc::Sender<DispatcherCommand>,
}

impl TestDispatcher {
    fn spawn() -> Self {
        let (to_dispatcher, rx) = mpsc::channel::<DispatcherCommand>(10);
        let mut dp = Ax25Dispatcher::new(rx);
        tokio::spawn(async move { dp.run().await });
        Self { to_dispatcher }
    }

    /// Registers a port and brings it up, so `FrameOut` can succeed
    /// against it. Returns the receiving end applications would see as
    /// outbound traffic leaving that port.
    async fn register_port(&self, port_id: PortId, address: Address) -> mpsc::Receiver<Frame> {
        let (port_tx, port_rx) = mpsc::channel(10);
        self.to_dispatcher
            .send(DispatcherCommand::RegisterPort {
                port_id: port_id.clone(),
                address,
                paclen: 256,
                window: 2,
                port_tx,
            })
            .await
            .unwrap();
        self.to_dispatcher
            .send(DispatcherCommand::PortStatus {
                port_id,
                status: PortStatus::Up,
            })
            .await
            .unwrap();
        port_rx
    }

    async fn frame_in(&self, frame: Frame, port_id: PortId) {
        self.to_dispatcher
            .send(DispatcherCommand::FrameIn { frame, port_id })
            .await
            .unwrap();
    }

    fn sender(&self) -> mpsc::Sender<DispatcherCommand> {
        self.to_dispatcher.clone()
    }
}

fn ui_frame(source: Address, destination: Address, payload: &str) -> Frame {
    Frame {
        source,
        destination,
        repeaters: vec![],
        command_response: CommandResponse::Command,
        poll_final: true,
        frame: FrameType::Unnumbered(UnnumberedFrame {
            kind: UnnumberedType::Ui {
                pid: PID_NO_LAYER_3,
                payload: payload.as_bytes().to_vec(),
            },
        }),
    }
}

fn digipeaters(count: usize) -> Vec<Address> {
    (0..count)
        .map(|i| Address::try_from(format!("DIGI{}-0", i).as_str()).unwrap())
        .collect()
}

/// Lets a concurrently spawned task make progress up to its next await
/// point (e.g. registering as a pending reader in `recvmsg`) before the
/// caller continues, without a real time-based sleep.
async fn yield_a_bit() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn test_bind_succeeds_when_a_port_is_bound_to_the_address() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let _port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );

    assert_eq!(socket.bind(address, Some(port_id)).await, Ok(()));
}

#[tokio::test]
async fn test_bind_fails_when_no_port_is_bound_to_the_address() {
    let dispatcher = TestDispatcher::spawn();
    let address: Address = "EI4JKB-7".try_into().unwrap();

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );

    assert!(socket.bind(address, None).await.is_err());
}

#[tokio::test]
async fn test_connect_rejects_more_than_eight_digipeaters() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let _port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket.bind(address, Some(port_id)).await.unwrap();

    let remote: Address = "N0CALL-1".try_into().unwrap();

    assert_eq!(
        socket.connect(remote, digipeaters(9)).await,
        Err(SessionError::TooManyDigipeaters)
    );
}

#[tokio::test]
async fn test_sendmsg_requires_connect_first() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let mut port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket.bind(address.clone(), Some(port_id)).await.unwrap();

    assert_eq!(
        socket.sendmsg(b"hi".to_vec()).await,
        Err(SessionError::RemoteNotSet)
    );

    let remote: Address = "N0CALL-1".try_into().unwrap();
    let digis = digipeaters(2);
    socket.connect(remote.clone(), digis.clone()).await.unwrap();
    socket.sendmsg(b"hi".to_vec()).await.unwrap();

    let frame = port_rx.recv().await.unwrap();
    assert_eq!(frame.source, address);
    assert_eq!(frame.destination, remote);
    assert_eq!(
        frame
            .repeaters
            .iter()
            .map(|d| d.address.clone())
            .collect::<Vec<_>>(),
        digis
    );
    assert!(frame.repeaters.iter().all(|d| !d.has_repeated));
}

#[tokio::test]
async fn test_sendto_does_not_require_connect_and_rejects_too_many_digipeaters() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let mut port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket.bind(address.clone(), Some(port_id)).await.unwrap();

    let dest: Address = "N0CALL-1".try_into().unwrap();
    socket
        .sendto(dest.clone(), vec![], b"hi".to_vec())
        .await
        .unwrap();

    let frame = port_rx.recv().await.unwrap();
    assert_eq!(frame.source, address);
    assert_eq!(frame.destination, dest);
    assert!(frame.repeaters.is_empty());

    assert_eq!(
        socket.sendto(dest, digipeaters(9), b"hi".to_vec()).await,
        Err(SessionError::TooManyDigipeaters)
    );
}

#[tokio::test]
async fn test_sendto_does_not_disturb_the_connected_remote() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let mut port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket.bind(address, Some(port_id)).await.unwrap();

    let connected_remote: Address = "N0CALL-1".try_into().unwrap();
    socket
        .connect(connected_remote.clone(), vec![])
        .await
        .unwrap();

    // A one-off sendto() to a different peer must not overwrite the
    // remote/digipeater path connect() established.
    let other_dest: Address = "N1CALL-2".try_into().unwrap();
    socket
        .sendto(other_dest.clone(), vec![], b"one-off".to_vec())
        .await
        .unwrap();
    let frame = port_rx.recv().await.unwrap();
    assert_eq!(frame.destination, other_dest);

    // sendmsg() afterwards must still target the address connect() set,
    // not the one from the intervening sendto().
    socket.sendmsg(b"to connected peer".to_vec()).await.unwrap();
    let frame = port_rx.recv().await.unwrap();
    assert_eq!(frame.destination, connected_remote);
}

#[tokio::test]
async fn test_recvmsg_blocks_until_a_frame_arrives() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let _port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket
        .bind(address.clone(), Some(port_id.clone()))
        .await
        .unwrap();

    let socket = Arc::new(socket);
    let recv_socket = socket.clone();
    let recv_task = tokio::spawn(async move { recv_socket.recvmsg().await });

    // Give the recvmsg() call a chance to register as a pending reader
    // before the frame arrives, exercising the blocking path
    // rather than the already-buffered one.
    yield_a_bit().await;

    let remote: Address = "N0CALL-1".try_into().unwrap();
    dispatcher
        .frame_in(
            ui_frame(remote.clone(), address.clone(), "hello"),
            port_id.clone(),
        )
        .await;

    let datagram = recv_task.await.unwrap().unwrap();
    assert_eq!(datagram.source, remote);
    assert_eq!(datagram.destination, address);
    assert_eq!(datagram.port_id, port_id);
    assert_eq!(datagram.payload, b"hello");
}

#[tokio::test]
async fn test_try_recvmsg_returns_empty_buffer_immediately() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let _port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket.bind(address, Some(port_id)).await.unwrap();

    assert_eq!(socket.try_recvmsg().await, Err(SessionError::EmptyBuffer));
}

#[tokio::test]
async fn test_close_errors_out_a_pending_recvmsg_and_rejects_further_calls() {
    let dispatcher = TestDispatcher::spawn();
    let port_id = PortId::new("vhf".to_string());
    let address: Address = "EI4JKB-7".try_into().unwrap();
    let _port_rx = dispatcher
        .register_port(port_id.clone(), address.clone())
        .await;

    let socket = Ax25Socket::new(
        SocketType::Datagram,
        PID_NO_LAYER_3,
        dispatcher.sender(),
        10,
    );
    socket.bind(address, Some(port_id)).await.unwrap();

    let socket = Arc::new(socket);
    let recv_socket = socket.clone();
    let recv_task = tokio::spawn(async move { recv_socket.recvmsg().await });

    yield_a_bit().await;

    socket.close().await.unwrap();

    assert_eq!(recv_task.await.unwrap(), Err(SessionError::SocketClosed));

    assert_eq!(
        socket.sendmsg(b"hi".to_vec()).await,
        Err(SessionError::SocketNotBound)
    );
}
