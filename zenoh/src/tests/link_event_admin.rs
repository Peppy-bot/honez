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

//! The admin space of each session publishes the link events of its transports
//! under `@/<zid>/session/transport/<unicast|multicast>/<peer>/link/<hash>`. The
//! transport calls this callback on a blocking thread of the `Net` runtime of
//! zenoh and waits for it. A task of the same runtime can hold the map of the
//! transports while it needs a thread of the runtime to continue, so a callback
//! that waits for that map can hold each blocking thread of the runtime.

use std::{net::SocketAddr, time::Duration};

use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use zenoh_config::WhatAmI;
use zenoh_core::ztimeout;
use zenoh_link::EndPoint;
use zenoh_test::get_free_tcp_port;

use crate::{
    api::{config::Config, session::open},
    sample::SampleKind,
    Session,
};

const TIMEOUT: Duration = Duration::from_secs(60);

/// A peer that only connects to `connect` and listens on `listen`: no scouting,
/// so the test makes each link.
async fn peer(listen: Vec<EndPoint>, connect: Vec<EndPoint>) -> Session {
    let mut config = Config::default();
    config.set_mode(Some(WhatAmI::Peer)).unwrap();
    config.scouting.multicast.set_enabled(Some(false)).unwrap();
    config.scouting.gossip.set_enabled(Some(false)).unwrap();
    config.listen.endpoints.set(listen).unwrap();
    config
        .connect
        .endpoints
        .set(connect.into_iter().map(Into::into).collect())
        .unwrap();
    open(config).await.unwrap()
}

/// Relays the first connection of `listener` to `target`. An abort of the task
/// closes both sockets with no Close message of zenoh, as a link that fails does.
fn relay(listener: TcpListener, target: SocketAddr) -> JoinHandle<()> {
    tokio::spawn(async move {
        let (mut inbound, _) = listener.accept().await.unwrap();
        let mut outbound = TcpStream::connect(target).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_admin_space_publishes_a_closed_link_while_the_map_of_the_transports_is_held() {
    let port = get_free_tcp_port();
    let listened: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let b = peer(vec![listened], vec![]).await;

    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_addr = relay_listener.local_addr().unwrap();
    let relay = relay(relay_listener, format!("127.0.0.1:{port}").parse().unwrap());
    let through_relay: EndPoint = format!("tcp/{relay_addr}").parse().unwrap();
    let a = peer(vec![], vec![through_relay]).await;

    let transports = ztimeout!(a
        .info()
        .transport_events_listener()
        .history(true)
        .with(flume::bounded(16)))
    .unwrap();
    loop {
        let event = ztimeout!(transports.recv_async()).unwrap();
        if event.kind() == SampleKind::Put && *event.transport().zid() == b.zid() {
            break;
        }
    }

    let links_of_b = format!("@/{}/session/transport/unicast/{}/link/*", a.zid(), b.zid());
    let admin = ztimeout!(a.declare_subscriber(&links_of_b).with(flume::bounded(16))).unwrap();

    let held = a
        .static_runtime()
        .unwrap()
        .manager()
        .hold_transports_unicast_lock()
        .await;
    relay.abort();

    // The transport of `a` sees the link fail while the test holds the map, and
    // the callback of the admin space must publish the closed link all the same.
    loop {
        let sample = ztimeout!(admin.recv_async()).unwrap();
        if sample.kind() == SampleKind::Delete {
            break;
        }
    }
    drop(held);

    ztimeout!(a.close()).unwrap();
    ztimeout!(b.close()).unwrap();
}
