# uax25 - A userspace AX.25 Rust implementation

This is an early stage project where I have been playing around with the idea of doing a userspace implementation of AX.25, motivated by an interest in packet radio and following the recent removal of AX.25 from the main Linux kernel tree in 7.1.

So far, I have implemented an AX.25 packet parser and model, based on the AX.25 v2.0 specification, a KISS framer/decoder, a `Dispatcher` that routes frames between AX.25 ports and sessions, and an `Ax25Socket`/`Ax25Session` pair exposing a socket-like API (`bind`, `connect`, `sendmsg`, `sendto`, `recvmsg`, `try_recvmsg`, `close`) on top of it. Currently for `SocketType::Datagram` (connection-less UI frame) sessions; `SocketType::SeqPacket` (connected mode) is the next milestone.

Build the project:
```
cargo build
```

`main.rs` is currently a small diagnostic/demo program, not the planned `uax25d` daemon: it brings up two `Ax25Port`s (one serial, one TCP) and binds an `Ax25Socket` to each of them. Then, it sends test frames between them every 30 seconds, printing whatever `Datagram` each socket receives.

Bind the VGC NR76 Bluetooth TNC to rfcomm0 (used by the "VGC-NR76" port):
```
sudo rfcomm bind 0 38:D2:00:XX:XX:XX 1
```

The "Remote Direwolf" port expects something speaking KISS-over-TCP at `127.0.0.1:8001` (e.g. Direwolf configured for a TCP KISS connection).

Run it:
```
RUST_LOG=debug ./target/debug/uax25

❯ RUST_LOG=debug ./target/debug/uax25
EI4JKB-4 --> EI4JKB-7 (pid 0xf0, port VGC-NR76): Hello from EI4JKB-4 (Baofeng)
EI4JKB-7 --> EI4JKB-4 (pid 0xf0, port Remote Direwolf): Hello from EI4JKB-7 (VGC
EI4JKB-4 --> EI4JKB-7 (pid 0xf0, port VGC-NR76): Hello from EI4JKB-4 (Baofeng)
EI4JKB-7 --> EI4JKB-4 (pid 0xf0, port Remote Direwolf): Hello from EI4JKB-7 (VGC
EI4JKB-4 --> EI4JKB-7 (pid 0xf0, port VGC-NR76): Hello from EI4JKB-4 (Baofeng)
EI4JKB-7 --> EI4JKB-4 (pid 0xf0, port Remote Direwolf): Hello from EI4JKB-7 (VGC
EI4JKB-7 --> EI4JKB-4 (pid 0xf0, port Remote Direwolf): Hello from EI4JKB-7 (VGC
EI4JKB-4 --> EI4JKB-7 (pid 0xf0, port VGC-NR76): Hello from EI4JKB-4 (Baofeng)
EI4JKB-7 --> EI4JKB-4 (pid 0xf0, port Remote Direwolf): Hello from EI4JKB-7 (VGC-NR76)
EI4JKB-7 --> EI4JKB-4 (pid 0xf0, port Remote Direwolf): Hello from EI4JKB-7 (VGC-NR76)

```

## What I would like this package to be

The `Dispatcher` and `Ax25Socket`'s `Datagram` support described above are already implemented. What follows is what's still outstanding: the `SeqPacket` state machine, the `uax25d` daemon binary itself, the client/IPC layer, and kernel-networking interop.

I would like next to create an AX.25 daemon `uax25d` that implements the AX.25 state machine and supports connection-oriented AX.25 sessions.
### Architecture
```
        Radio A                Radio B
       ┌───────┐              ┌───────┐
       │  TNC  │              │  TNC  │
       └───┬───┘              └───┬───┘
           │ KISS/serial or TCP   │ KISS/serial or TCP
           ▼                      ▼
     ┌───────────┐          ┌───────────┐
     │  Ax25Port │          │  Ax25Port │
     └─────┬─────┘          └─────┬─────┘
           │                      │
           └──────────┬───────────┘
                       ▼
  ┌──────────────────────────────────────────────────┐
  │                      uax25d                       │
  │               ┌───────────────────┐               │
  │               │    Dispatcher     │               │
  │               │     (router)      │               │
  │               └─────────┬─────────┘               │
  │                         │                         │
  │         ┌───────────────┼───────────────┐         │
  │         ▼               ▼               ▼         │
  │   ┌────────────┐  ┌────────────┐  ┌────────────┐  │
  │   │ Ax25Socket │  │ Ax25Socket │  │ Ax25Socket │  │
  │   └─────┬──────┘  └─────┬──────┘  └──────┬─────┘  │
  └─────────┼───────────────┼────────────────┼────────┘
            │    IPC (unix socket)            │
            ▼               ▼                ▼
      ┌───────────┐   ┌───────────┐    ┌───────────┐
      │    BBS    │   │ uax25call │    │   APRS    │
      └───────────┘   └───────────┘    └───────────┘
```

### Radio communication

The idea is to support KISS, extending the current framer/decoder to also be capable of sending AX.25 packets within KISS frames to a radio using a KISS TNC. This would allow the use of any hardware or software (Direwolf) TNC. Communication with the TNC can be done via a serial interface or through a TCP socket.

Since `uax25d` is a daemon rather than a one-shot CLI tool, it will read a ports configuration file at startup (ideally the existing `/etc/ax25/axports`) instead of taking a single TNC's connection details as command-line flags, so it can manage several radios/TNCs concurrently, each under its own callsign + SSID.

### State machine

`uax25d` needs to support AX.25 connected-mode sessions: establishing and tearing down connections, tracking sequence numbers, retries, timers and flow control.

### Clients

`uax25d` should interoperate with clients, applications wanting to send AX.25 packets but also applications that want an AX.25 connection to a BBS or a mail provider. Communication between clients and `uax25d` will be done via IPC (unix sockets, for example). For this we will create uax25call, uax25listen, and basically an uax25 version of each of the tools in [linuxax25](https://linux-ax25.in-berlin.de/wiki/Main_Page). These tools will use IPC to communicate with `uax25d`, rather than AF_AX25 sockets with the Linux Kernel. For the client side, we must also provide a thin client library that facilitates the creation of new AX.25 applications.

### Kernel networking interoperation

One of the advantages of the AX.25 kernel implementation is the support of AF_AX25 sockets. These sockets not only give applications a way into the kernel's AX.25 implementation (connection handling, timers, AX.25 encapsulation, etc), but also expose `ax` network interfaces that can be bound to an IP address, making AX.25 just another layer-2 protocol on the networking stack.

This could be achieved by having `uax25d` set up `tun` interfaces, encapsulating IP packets into AX.25 frames and maintaining a mapping of IP addresses to callsigns.

## License

LGPL-3.0-or-later. See `COPYING.LESSER`.
