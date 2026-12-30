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

//! A transport calls `closed` of its callback only after the tasks of each of its
//! links have stopped, so that no message reaches the callback after `closed`. A
//! link that `close_link` (or the failure of the link) takes out of a transport
//! runs until it is closed, and a close of the transport in that time must wait
//! for it.

#![cfg(feature = "transport_tcp")]

use std::{
    any::Any,
    convert::TryFrom,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        mpsc, Arc, Mutex,
    },
    time::Duration,
};

use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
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

const TIMEOUT: Duration = Duration::from_secs(60);

/// Stops a callback until the test opens the gate, and tells the test that the
/// callback waits.
struct Gate {
    entered: UnboundedSender<()>,
    open: Mutex<mpsc::Receiver<()>>,
}

impl Gate {
    /// The gate, the receiver that tells that a callback waits, and the sender
    /// whose drop opens the gate.
    fn new() -> (Arc<Gate>, UnboundedReceiver<()>, mpsc::Sender<()>) {
        let (entered, entered_rx) = unbounded_channel();
        let (open_tx, open) = mpsc::channel();
        let gate = Arc::new(Gate {
            entered,
            open: Mutex::new(open),
        });
        (gate, entered_rx, open_tx)
    }

    fn pass(&self) {
        let _ = self.entered.send(());
        let _ = self.open.lock().unwrap().recv();
    }
}

#[derive(Default)]
struct Observed {
    messages_in_callback: AtomicUsize,
    closed_with_a_message_in_callback: AtomicBool,
    closed: AtomicBool,
}

struct GatedPeer {
    message_gate: Arc<Gate>,
    del_link_gate: Arc<Gate>,
    observed: Arc<Observed>,
}

impl TransportPeerEventHandler for GatedPeer {
    fn handle_message(&self, _msg: NetworkMessageMut) -> ZResult<()> {
        self.observed.messages_in_callback.fetch_add(1, SeqCst);
        self.message_gate.pass();
        self.observed.messages_in_callback.fetch_sub(1, SeqCst);
        Ok(())
    }

    fn new_link(&self, _link: Link) {}

    fn del_link(&self, _link: Link) {
        self.del_link_gate.pass();
    }

    fn closed(&self) {
        if self.observed.messages_in_callback.load(SeqCst) > 0 {
            self.observed
                .closed_with_a_message_in_callback
                .store(true, SeqCst);
        }
        self.observed.closed.store(true, SeqCst);
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Gives the gated callback to the transport of the acceptor, and the transport to
/// the test.
struct GatedAcceptor {
    peer: Arc<GatedPeer>,
    transports: UnboundedSender<TransportUnicast>,
}

impl TransportEventHandler for GatedAcceptor {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        let _ = self.transports.send(transport);
        Ok(self.peer.clone())
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

/// Tells the test that a link of the transport of the opener closes.
struct Opener {
    del_links: UnboundedSender<()>,
}

struct OpenerPeer {
    del_links: UnboundedSender<()>,
}

impl TransportPeerEventHandler for OpenerPeer {
    fn handle_message(&self, _msg: NetworkMessageMut) -> ZResult<()> {
        Ok(())
    }

    fn new_link(&self, _link: Link) {}

    fn del_link(&self, _link: Link) {
        let _ = self.del_links.send(());
    }

    fn closed(&self) {}

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl TransportEventHandler for Opener {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        _transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        Ok(Arc::new(OpenerPeer {
            del_links: self.del_links.clone(),
        }))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

fn peer_manager(
    id: u8,
    #[cfg_attr(not(feature = "transport_multilink"), allow(unused_variables))] max_links: usize,
    handler: Arc<dyn TransportEventHandler>,
) -> TransportManager {
    let unicast = TransportManagerBuilderUnicast::default();
    #[cfg(feature = "transport_multilink")]
    let unicast = unicast.max_links(max_links);
    TransportManager::builder()
        .whatami(WhatAmI::Peer)
        .zid(ZenohIdProto::try_from([id]).unwrap())
        .unicast(unicast)
        .build_test(handler)
        .unwrap()
}

/// `close_link` takes the first of the `links` of a transport out, and the transport
/// closes before the tasks of that link have stopped.
async fn close_a_transport_while_close_link_runs(links: usize) {
    honez_util::init_log_from_env_or("error");

    let (message_gate, mut message_waits, open_message_gate) = Gate::new();
    let (del_link_gate, mut del_link_waits, open_del_link_gate) = Gate::new();
    let observed = Arc::new(Observed::default());
    let (transports_tx, mut transports) = unbounded_channel();
    let acceptor = peer_manager(
        1,
        links,
        Arc::new(GatedAcceptor {
            peer: Arc::new(GatedPeer {
                message_gate,
                del_link_gate,
                observed: observed.clone(),
            }),
            transports: transports_tx,
        }),
    );
    let (del_links, mut opener_del_links) = unbounded_channel();
    let opener = peer_manager(2, links, Arc::new(Opener { del_links }));

    let endpoint: EndPoint = format!("tcp/127.0.0.1:{}", get_free_tcp_port())
        .parse()
        .unwrap();
    ztimeout!(acceptor.add_listener(endpoint.clone())).unwrap();
    let to_acceptor = ztimeout!(opener.open_transport_unicast(endpoint.clone())).unwrap();
    for _ in 1..links {
        ztimeout!(opener.open_transport_unicast(endpoint.clone())).unwrap();
    }
    let transport = ztimeout!(transports.recv()).unwrap();
    assert_eq!(transport.get_links().unwrap().len(), links);

    // A message of the opener is in the callback of the acceptor.
    let message = NetworkMessage::from(Push {
        wire_expr: "test".into(),
        ext_qos: QoSType::new(Priority::DEFAULT, CongestionControl::Block, false),
        ..Push::from(vec![0u8; 8])
    });
    to_acceptor.schedule(message.clone().as_mut()).unwrap();
    ztimeout!(message_waits.recv()).unwrap();

    // `close_link` takes the link out of the transport, and its callback waits: the
    // tasks of the link still run.
    let link = transport.get_links().unwrap().remove(0);
    let closing_link = {
        let transport = transport.clone();
        tokio::spawn(async move { transport.close_link(link).await })
    };
    ztimeout!(del_link_waits.recv()).unwrap();

    // The close of the transport runs as far as it can before the gates open. The opener
    // sees the close of a link that `close_link` left in the transport.
    let mut closing = Box::pin(transport.close());
    let closed_before_the_gates_open = if links == 1 {
        futures::poll!(&mut closing).is_ready()
    } else {
        ztimeout!(async {
            tokio::select! {
                _ = &mut closing => true,
                _ = opener_del_links.recv() => false,
            }
        })
    };

    drop(open_del_link_gate);
    drop(open_message_gate);
    if !closed_before_the_gates_open {
        ztimeout!(closing).unwrap();
    }
    let _ = ztimeout!(closing_link).unwrap();

    assert!(observed.closed.load(SeqCst));
    assert!(
        !observed.closed_with_a_message_in_callback.load(SeqCst),
        "the transport called `closed` while a message of a link that close_link took out was in the callback"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transport_calls_closed_after_the_tasks_of_a_link_that_close_link_took_out() {
    close_a_transport_while_close_link_runs(1).await;
}

#[cfg(feature = "transport_multilink")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transport_with_two_links_calls_closed_after_the_tasks_of_the_removed_link() {
    close_a_transport_while_close_link_runs(2).await;
}
