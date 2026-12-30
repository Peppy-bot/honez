//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! A peer that connects again while its transport closes gets a new transport on
//! both sides. A link that joined the closing transport would hide the new
//! transport of the peer from the handler, and close with the old one.

#![cfg(feature = "transport_tcp")]

use std::{
    any::Any,
    convert::TryFrom,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        mpsc, Arc, Mutex, OnceLock,
    },
    time::Duration,
};

use futures::future::BoxFuture;
use honez_core::ztimeout;
use honez_link::{EndPoint, Link};
use honez_protocol::{
    core::{CongestionControl, Priority, WhatAmI, ZenohIdProto},
    network::{
        push::{ext::QoSType, Push},
        NetworkMessage, NetworkMessageMut,
    },
};
use honez_result::ZResult;
use honez_test::get_free_tcp_port;
use honez_transport::{
    multicast::TransportMulticast,
    unicast::{TransportManagerBuilderUnicast, TransportUnicast},
    TransportEventHandler, TransportManager, TransportMulticastEventHandler, TransportPeer,
    TransportPeerEventHandler,
};
use tokio::{
    sync::{
        broadcast,
        mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    },
    task::JoinHandle,
};

const TIMEOUT: Duration = Duration::from_secs(60);

/// The callback of the first transport that waits until the test opens the gate.
#[derive(Clone, Copy, PartialEq)]
enum GatedCallback {
    DelLink,
    Closed,
}

/// The manager that opens the links.
#[derive(Clone, Copy)]
enum Opener {
    Peer,
    ClosingManager,
}

#[derive(Debug, PartialEq)]
enum Event {
    NewTransport(usize),
    CallbackWaits(usize),
    Closed(usize),
    Message(usize),
}

/// Reports what the handler of a manager gets, with the index of the transport.
/// The gated callback of the first transport waits until the sender of `gate` drops.
struct Handler {
    events: UnboundedSender<Event>,
    transports: UnboundedSender<TransportUnicast>,
    transports_count: AtomicUsize,
    gate: Option<(GatedCallback, Arc<Mutex<mpsc::Receiver<()>>>)>,
}

impl TransportEventHandler for Handler {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        let index = self.transports_count.fetch_add(1, SeqCst);
        let _ = self.events.send(Event::NewTransport(index));
        let _ = self.transports.send(transport);
        Ok(Arc::new(PeerHandler {
            index,
            events: self.events.clone(),
            gate: self.gate.clone().filter(|_| index == 0),
        }))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

struct PeerHandler {
    index: usize,
    events: UnboundedSender<Event>,
    gate: Option<(GatedCallback, Arc<Mutex<mpsc::Receiver<()>>>)>,
}

impl PeerHandler {
    fn pass_gate(&self, callback: GatedCallback) {
        if let Some((_, gate)) = self.gate.as_ref().filter(|(gated, _)| *gated == callback) {
            let _ = self.events.send(Event::CallbackWaits(self.index));
            let _ = gate.lock().unwrap().recv();
        }
    }
}

impl TransportPeerEventHandler for PeerHandler {
    fn handle_message(&self, _msg: NetworkMessageMut) -> ZResult<()> {
        let _ = self.events.send(Event::Message(self.index));
        Ok(())
    }

    fn new_link(&self, _link: Link) {}

    fn del_link(&self, _link: Link) {
        self.pass_gate(GatedCallback::DelLink);
    }

    fn closed(&self) {
        self.pass_gate(GatedCallback::Closed);
        let _ = self.events.send(Event::Closed(self.index));
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Node {
    manager: TransportManager,
    events: UnboundedReceiver<Event>,
    transports: UnboundedReceiver<TransportUnicast>,
}

impl Node {
    fn new(id: u8, is_lowlatency: bool) -> Self {
        Self::build(id, unicast_config(is_lowlatency), None)
    }

    /// The node, and the sender whose drop opens the gate.
    fn gated(id: u8, is_lowlatency: bool, callback: GatedCallback) -> (Self, mpsc::Sender<()>) {
        let (open_gate, gate) = mpsc::channel();
        let gate = Some((callback, Arc::new(Mutex::new(gate))));
        (
            Self::build(id, unicast_config(is_lowlatency), gate),
            open_gate,
        )
    }

    fn build(
        id: u8,
        unicast: TransportManagerBuilderUnicast,
        gate: Option<(GatedCallback, Arc<Mutex<mpsc::Receiver<()>>>)>,
    ) -> Self {
        let (events_tx, events) = unbounded_channel();
        let (transports_tx, transports) = unbounded_channel();
        let manager = TransportManager::builder()
            .whatami(WhatAmI::Peer)
            .zid(ZenohIdProto::try_from([id]).unwrap())
            .unicast(unicast)
            .wait_before_close(Duration::from_millis(500))
            .build_test(Arc::new(Handler {
                events: events_tx,
                transports: transports_tx,
                transports_count: AtomicUsize::new(0),
                gate,
            }))
            .unwrap();
        Self {
            manager,
            events,
            transports,
        }
    }

    async fn listen(&self) -> EndPoint {
        let endpoint: EndPoint = format!("tcp/127.0.0.1:{}", get_free_tcp_port())
            .parse()
            .unwrap();
        ztimeout!(self.manager.add_listener(endpoint.clone())).unwrap();
        endpoint
    }

    async fn next_event(&mut self) -> Event {
        ztimeout!(self.events.recv()).unwrap()
    }

    async fn next_transport(&mut self) -> TransportUnicast {
        ztimeout!(self.transports.recv()).unwrap()
    }
}

/// The close of a link writes the messages that wait, and gives each write one keep-alive
/// period of 500 ms.
fn unicast_config(is_lowlatency: bool) -> TransportManagerBuilderUnicast {
    TransportManager::config_unicast()
        .lease(Duration::from_secs(10))
        .keep_alive(20)
        .lowlatency(is_lowlatency)
        .qos(!is_lowlatency)
}

/// The records of the managers of this test binary: a manager says there that a new
/// link waits for the transport that its peer already has.
fn log_records() -> broadcast::Receiver<String> {
    static RECORDS: OnceLock<broadcast::Sender<String>> = OnceLock::new();
    RECORDS
        .get_or_init(|| {
            let (records, _) = broadcast::channel(4096);
            let sender = records.clone();
            honez_util::log::init_log_with_callback(
                |metadata| metadata.target().ends_with("unicast::manager"),
                move |record| {
                    let _ = sender.send(record.message.unwrap_or_default());
                },
            );
            records
        })
        .subscribe()
}

/// A closing manager whose first transport waits in its gated callback.
struct ClosingTransport {
    closing: Node,
    /// The node that connects again: another node with the id of the first peer.
    after_cut: Node,
    old: TransportUnicast,
    closing_link: JoinHandle<ZResult<()>>,
    /// Connects `closing` and `after_cut`.
    second_connection: BoxFuture<'static, ZResult<TransportUnicast>>,
    open_gate: mpsc::Sender<()>,
}

impl ClosingTransport {
    async fn new(
        [closing_id, peer_id]: [u8; 2],
        is_lowlatency: bool,
        gated_callback: GatedCallback,
        opener: Opener,
    ) -> Self {
        let (mut closing, open_gate) = Node::gated(closing_id, is_lowlatency, gated_callback);
        let mut before_cut = Node::new(peer_id, is_lowlatency);
        let after_cut = Node::new(peer_id, is_lowlatency);
        let (first_connection, second_connection) = match opener {
            Opener::Peer => {
                let listener = closing.listen().await;
                (
                    connection(&before_cut, listener.clone()),
                    connection(&after_cut, listener),
                )
            }
            Opener::ClosingManager => (
                connection(&closing, before_cut.listen().await),
                connection(&closing, after_cut.listen().await),
            ),
        };

        ztimeout!(first_connection).unwrap();
        assert_eq!(closing.next_event().await, Event::NewTransport(0));
        let old = closing.next_transport().await;
        before_cut.next_transport().await;

        let link = old.get_links().unwrap().remove(0);
        let closing_link = {
            let old = old.clone();
            tokio::spawn(async move { old.close_link(link).await })
        };
        assert_eq!(closing.next_event().await, Event::CallbackWaits(0));

        Self {
            closing,
            after_cut,
            old,
            closing_link,
            second_connection,
            open_gate,
        }
    }

    /// Returns when the second connection waits for the end of the old transport.
    async fn second_connection_waits(&mut self, records: &mut broadcast::Receiver<String>) {
        let waits = format!(
            "[{}] Waiting for the status of the transport with peer: {}",
            self.closing.manager.zid(),
            self.after_cut.manager.zid()
        );
        ztimeout!(async {
            tokio::select! {
                connected = &mut self.second_connection => panic!(
                    "the connection ended while the old transport was closing, with {connected:?}: \
                     the links of the old transport are {:?}",
                    self.old.get_links()
                ),
                _ = async { while records.recv().await.unwrap() != waits {} } => {}
            }
        });
    }
}

fn connection(opener: &Node, listener: EndPoint) -> BoxFuture<'static, ZResult<TransportUnicast>> {
    let manager = opener.manager.clone();
    Box::pin(async move { manager.open_transport_unicast(listener).await })
}

/// The handlers of both nodes get a new transport, and each new transport carries a
/// message.
async fn assert_new_transport(closing: &mut Node, after_cut: &mut Node) {
    assert_eq!(closing.next_event().await, Event::NewTransport(1));
    assert_eq!(after_cut.next_event().await, Event::NewTransport(0));

    let from_closing = closing.next_transport().await;
    let to_closing = after_cut.next_transport().await;
    assert_eq!(
        closing
            .manager
            .get_transport_unicast(&after_cut.manager.zid())
            .await,
        Some(from_closing.clone())
    );
    to_closing
        .schedule(message(8, CongestionControl::Block).as_mut())
        .unwrap();
    assert_eq!(closing.next_event().await, Event::Message(1));
    from_closing
        .schedule(message(8, CongestionControl::Block).as_mut())
        .unwrap();
    assert_eq!(after_cut.next_event().await, Event::Message(0));
}

fn message(payload: usize, congestion_control: CongestionControl) -> NetworkMessage {
    NetworkMessage::from(Push {
        wire_expr: "test".into(),
        ext_qos: QoSType::new(Priority::DEFAULT, congestion_control, false),
        ..Push::from(vec![0u8; payload])
    })
}

async fn reconnect_while_closing(
    ids: [u8; 2],
    is_lowlatency: bool,
    gated_callback: GatedCallback,
    opener: Opener,
) {
    let mut records = log_records();
    let mut transport = ClosingTransport::new(ids, is_lowlatency, gated_callback, opener).await;
    transport.second_connection_waits(&mut records).await;

    drop(transport.open_gate);
    ztimeout!(transport.second_connection).unwrap();
    let _ = ztimeout!(transport.closing_link).unwrap();
    assert_eq!(transport.closing.next_event().await, Event::Closed(0));
    assert_new_transport(&mut transport.closing, &mut transport.after_cut).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_connects_again_while_its_last_link_closes_gets_a_new_transport() {
    reconnect_while_closing([1, 2], false, GatedCallback::DelLink, Opener::Peer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_manager_that_connects_again_while_its_last_link_closes_makes_a_new_transport() {
    reconnect_while_closing(
        [3, 4],
        false,
        GatedCallback::DelLink,
        Opener::ClosingManager,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_connects_again_during_the_closed_callback_gets_a_new_transport() {
    reconnect_while_closing([5, 6], false, GatedCallback::Closed, Opener::Peer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lowlatency_peer_that_connects_again_during_the_closed_callback_gets_a_new_transport() {
    reconnect_while_closing([7, 8], true, GatedCallback::Closed, Opener::Peer).await;
}

/// A second close of the old transport can run after the new transport is there.
async fn close_twice_while_reconnecting(
    ids: [u8; 2],
    is_lowlatency: bool,
    gated_callback: GatedCallback,
) {
    let mut records = log_records();
    let mut transport =
        ClosingTransport::new(ids, is_lowlatency, gated_callback, Opener::Peer).await;
    transport.second_connection_waits(&mut records).await;
    let mut closing_again = Box::pin(transport.old.close());
    assert!(futures::poll!(&mut closing_again).is_pending());

    drop(transport.open_gate);
    let (connected, closed_link, closed_again) = ztimeout!(async {
        tokio::join!(
            transport.second_connection,
            transport.closing_link,
            closing_again
        )
    });
    connected.unwrap();
    let _ = closed_link.unwrap();
    closed_again.unwrap();
    assert_eq!(transport.closing.next_event().await, Event::Closed(0));
    assert_new_transport(&mut transport.closing, &mut transport.after_cut).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_close_of_the_old_transport_leaves_the_new_one() {
    close_twice_while_reconnecting([9, 10], false, GatedCallback::DelLink).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_close_of_the_old_lowlatency_transport_leaves_the_new_one() {
    close_twice_while_reconnecting([11, 12], true, GatedCallback::Closed).await;
}

/// `close_link` is a future of the caller, who can drop it, for example at a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_gets_a_new_transport_after_a_dropped_close_of_its_last_link() {
    let mut transport =
        ClosingTransport::new([13, 14], false, GatedCallback::DelLink, Opener::Peer).await;
    transport.closing_link.abort();
    assert!(ztimeout!(transport.closing_link)
        .unwrap_err()
        .is_cancelled());

    ztimeout!(transport.second_connection).unwrap();
    assert_eq!(transport.closing.next_event().await, Event::Closed(0));
    assert_new_transport(&mut transport.closing, &mut transport.after_cut).await;
}

/// The close of a WebSocket or TLS link writes to its socket, which waits while a peer
/// that is gone does not read.
#[cfg(feature = "transport_ws")]
mod peer_that_does_not_read {
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::sync::CancellationToken;

    use super::*;

    /// Relays one connection to `port` until the token is cancelled. From then on it reads
    /// nothing, with its sockets open.
    async fn spawn_relay(port: u16) -> (u16, CancellationToken) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_port = listener.local_addr().unwrap().port();
        let cut = CancellationToken::new();
        let is_cut = cut.clone();
        tokio::spawn(async move {
            let (mut opener, _) = listener.accept().await.unwrap();
            let mut acceptor = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let _ = is_cut
                .run_until_cancelled(tokio::io::copy_bidirectional(&mut opener, &mut acceptor))
                .await;
            std::future::pending::<()>().await;
        });
        (relay_port, cut)
    }

    /// The transport of a peer that does not read closes with a full socket, when the lease
    /// of `peer_config` expires or when the push of a message that cannot be dropped fails.
    async fn reconnect_with_a_full_socket(
        [closing_id, peer_id]: [u8; 2],
        peer_config: TransportManagerBuilderUnicast,
        congestion_control: CongestionControl,
    ) {
        log_records();
        let port = get_free_tcp_port();
        let listener: EndPoint = format!("ws/127.0.0.1:{port}").parse().unwrap();
        let mut closing = Node::new(closing_id, false);
        ztimeout!(closing.manager.add_listener(listener.clone())).unwrap();
        let (relay_port, cut) = spawn_relay(port).await;
        let through_relay = format!("ws/127.0.0.1:{relay_port}").parse().unwrap();
        let before_cut = Node::build(peer_id, peer_config, None);
        ztimeout!(connection(&before_cut, through_relay)).unwrap();
        assert_eq!(closing.next_event().await, Event::NewTransport(0));
        let old = closing.next_transport().await;

        cut.cancel();
        let large = message(1 << 20, congestion_control);
        let closed = ztimeout!(async {
            loop {
                if let Ok(event) = closing.events.try_recv() {
                    break event;
                }
                let _ = tokio::task::block_in_place(|| old.schedule(large.clone().as_mut()));
                tokio::task::yield_now().await;
            }
        });
        assert_eq!(closed, Event::Closed(0));

        let mut after_cut = Node::new(peer_id, false);
        ztimeout!(connection(&after_cut, listener)).unwrap();
        assert_new_transport(&mut closing, &mut after_cut).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_peer_gets_a_new_transport_after_its_lease_while_its_old_socket_waits() {
        let peer_config = unicast_config(false).lease(Duration::from_secs(1));
        reconnect_with_a_full_socket([15, 16], peer_config, CongestionControl::Drop).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_peer_gets_a_new_transport_after_a_failed_push_while_its_old_socket_waits() {
        reconnect_with_a_full_socket([17, 18], unicast_config(false), CongestionControl::Block)
            .await;
    }
}
