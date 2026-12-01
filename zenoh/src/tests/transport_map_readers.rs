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

//! A handshake holds the lock of the map of the transports of a session across its
//! awaits, and needs a thread of a zenoh runtime to continue. A callback of zenoh, a
//! sync function of the API, or a query of the admin space can run on a thread of a
//! zenoh runtime, so none of them waits for that lock: when the threads of a runtime
//! wait for it, the handshake that holds it cannot continue. The tests hold the lock
//! and require each of them to complete.

use std::{net::SocketAddr, time::Duration};

use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use zenoh_config::WhatAmI;
use zenoh_core::{ztimeout, Wait};
use zenoh_link::EndPoint;
use zenoh_test::get_free_tcp_port;

use crate::{
    api::{config::Config, session::open},
    sample::SampleKind,
    Session,
};

const TIMEOUT: Duration = Duration::from_secs(60);

/// A peer that only connects to `connect` and listens on `listen`: no scouting,
/// so the test makes each link. Its admin space answers queries.
async fn peer(listen: Vec<EndPoint>, connect: Vec<EndPoint>) -> Session {
    let mut config = Config::default();
    config.set_mode(Some(WhatAmI::Peer)).unwrap();
    config.scouting.multicast.set_enabled(Some(false)).unwrap();
    config.scouting.gossip.set_enabled(Some(false)).unwrap();
    config
        .insert_json5(
            "adminspace",
            r#"{ enabled: true, permissions: { read: true } }"#,
        )
        .unwrap();
    config.listen.endpoints.set(listen).unwrap();
    config
        .connect
        .endpoints
        .set(connect.into_iter().map(Into::into).collect())
        .unwrap();
    open(config).await.unwrap()
}

/// Waits until `session` has a transport with `peer`.
async fn wait_for_transport(session: &Session, peer: &Session) {
    let transports = ztimeout!(session
        .info()
        .transport_events_listener()
        .history(true)
        .with(flume::bounded(16)))
    .unwrap();
    loop {
        let event = ztimeout!(transports.recv_async()).unwrap();
        if event.kind() == SampleKind::Put && *event.transport().zid() == peer.zid() {
            break;
        }
    }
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

/// Runs `read` on a thread that blocks while `read` waits, as a callback on a thread
/// of a zenoh runtime does.
fn read_on_a_blocking_thread<T: Send + 'static>(
    session: &Session,
    read: impl FnOnce(Session) -> T + Send + 'static,
) -> JoinHandle<T> {
    let session = session.clone();
    tokio::task::spawn_blocking(move || read(session))
}

/// The number of replies to a query of `selector`.
fn count_replies(session: &Session, selector: String) -> usize {
    let replies = session.get(selector).wait().unwrap();
    let mut count = 0;
    while replies.recv().is_ok() {
        count += 1;
    }
    count
}

/// The admin space publishes the link events of each transport under
/// `@/<zid>/session/transport/<unicast|multicast>/<peer>/link/<hash>`. The transport
/// calls this callback on a blocking thread of the `Net` runtime of zenoh and waits
/// for it.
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
    wait_for_transport(&a, &b).await;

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

/// The info functions of the API and the queries of the session and router admin
/// spaces read the transports of a session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_api_and_the_admin_space_read_the_transports_while_the_map_of_the_transports_is_held() {
    let port = get_free_tcp_port();
    let listened: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let b = peer(vec![listened.clone()], vec![]).await;
    let a = peer(vec![], vec![listened]).await;
    wait_for_transport(&a, &b).await;

    let held = a
        .static_runtime()
        .unwrap()
        .manager()
        .hold_transports_unicast_lock()
        .await;

    let peers = read_on_a_blocking_thread(&a, |a| a.info().peers_zid().wait().collect::<Vec<_>>());
    assert_eq!(ztimeout!(peers).unwrap(), vec![b.zid()]);

    let transports = read_on_a_blocking_thread(&a, |a| a.info().transports().wait().count());
    assert_eq!(ztimeout!(transports).unwrap(), 1);

    let links = read_on_a_blocking_thread(&a, |a| a.info().links().wait().count());
    assert_eq!(ztimeout!(links).unwrap(), 1);

    let session_admin = read_on_a_blocking_thread(&a, |a| {
        count_replies(&a, format!("@/{}/session/transport/unicast/*", a.zid()))
    });
    assert_eq!(ztimeout!(session_admin).unwrap(), 1);

    let router_admin =
        read_on_a_blocking_thread(&a, |a| count_replies(&a, format!("@/{}/peer", a.zid())));
    assert_eq!(ztimeout!(router_admin).unwrap(), 1);

    drop(held);

    ztimeout!(a.close()).unwrap();
    ztimeout!(b.close()).unwrap();
}
