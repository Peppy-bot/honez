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

//! `TransportManager::close_unicast` deletes the listeners, takes the transports
//! out of the map and closes them one by one. A handshake that a listener started
//! before that does not end with the listener: when its `OpenSyn` comes after the
//! transports left the map, the closed manager must not make a transport of it,
//! because nothing closes such a transport and the other peer keeps it open.

#![cfg(feature = "transport_tcp")]

use std::{convert::TryFrom, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpListener, TcpStream,
    },
    sync::oneshot,
};
use zenoh_core::ztimeout;
use zenoh_link::EndPoint;
use zenoh_protocol::core::{WhatAmI, ZenohIdProto};
use zenoh_result::ZResult;
use zenoh_test::get_free_tcp_port;
use zenoh_transport::{
    multicast::TransportMulticast,
    unicast::{TransportManagerBuilderUnicast, TransportUnicast},
    DummyTransportPeerEventHandler, TransportEventHandler, TransportManager,
    TransportMulticastEventHandler, TransportPeer, TransportPeerEventHandler,
};

const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct SHDummy;

impl TransportEventHandler for SHDummy {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        _transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        Ok(Arc::new(DummyTransportPeerEventHandler))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

fn peer_manager(id: u8) -> TransportManager {
    TransportManager::builder()
        .whatami(WhatAmI::Peer)
        .zid(ZenohIdProto::try_from([id]).unwrap())
        .unicast(TransportManagerBuilderUnicast::default())
        .build_test(Arc::new(SHDummy))
        .unwrap()
}

/// Reads one batch of a streamed link: its 2-byte little-endian length, then the
/// batch.
async fn read_batch(rx: &mut OwnedReadHalf) -> Vec<u8> {
    let mut len = [0u8; 2];
    rx.read_exact(&mut len).await.unwrap();
    let mut batch = vec![0u8; u16::from_le_bytes(len) as usize];
    rx.read_exact(&mut batch).await.unwrap();
    [len.to_vec(), batch].concat()
}

async fn pump(mut rx: OwnedReadHalf, mut tx: OwnedWriteHalf) {
    let mut buf = [0u8; 16384];
    loop {
        match rx.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if tx.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        }
    }
}

/// A proxy for one connection that forwards the first batch of the opener (its
/// `InitSyn`) and each byte of the listener, holds the second batch of the
/// opener (its `OpenSyn`), says on `held` that it holds it, and forwards it when
/// `release` fires.
async fn spawn_open_syn_holding_proxy(
    listener: TcpListener,
    target: String,
    held: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
) {
    tokio::spawn(async move {
        let (opener, _) = listener.accept().await.unwrap();
        let acceptor = TcpStream::connect(target).await.unwrap();
        let (mut opener_rx, opener_tx) = opener.into_split();
        let (acceptor_rx, mut acceptor_tx) = acceptor.into_split();
        tokio::spawn(pump(acceptor_rx, opener_tx));

        let init_syn = read_batch(&mut opener_rx).await;
        acceptor_tx.write_all(&init_syn).await.unwrap();
        let open_syn = read_batch(&mut opener_rx).await;
        held.send(()).unwrap();
        release.await.unwrap();
        acceptor_tx.write_all(&open_syn).await.unwrap();
        pump(opener_rx, acceptor_tx).await;
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_manager_makes_no_transport_of_a_handshake_that_ends_after_its_close() {
    zenoh_util::init_log_from_env_or("error");

    let acceptor = peer_manager(1);
    let port = get_free_tcp_port();
    let listened: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    ztimeout!(acceptor.add_listener(listened)).unwrap();

    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let through_proxy: EndPoint = format!("tcp/{}", proxy.local_addr().unwrap())
        .parse()
        .unwrap();
    let (held_tx, held_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    spawn_open_syn_holding_proxy(proxy, format!("127.0.0.1:{port}"), held_tx, release_rx).await;

    let opener = peer_manager(2);
    let open = tokio::spawn(async move { opener.open_transport_unicast(through_proxy).await });

    // The acceptor has answered the InitSyn, and the OpenSyn waits in the proxy.
    // `TransportManager::close` closes the unicast transports one by one before it
    // stops the tasks of the manager, the task of this handshake too: the OpenSyn
    // comes in that time.
    ztimeout!(held_rx).unwrap();
    ztimeout!(acceptor.close_unicast());
    release_tx.send(()).unwrap();

    let opened = ztimeout!(open).unwrap();
    assert!(
        opened.is_err(),
        "a closed manager made a transport of a handshake that ended after its close"
    );
    assert!(ztimeout!(acceptor.get_transports_unicast()).is_empty());
}
