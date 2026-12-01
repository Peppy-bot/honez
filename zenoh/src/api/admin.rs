//
// Copyright (c) 2023 ZettaScale Technology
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
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

use zenoh_config::{WhatAmI, ZenohId};
use zenoh_core::Wait;
use zenoh_keyexpr::{keyexpr, OwnedKeyExpr};
use zenoh_link::Locator;
use zenoh_macros::ke;
use zenoh_protocol::core::{CongestionControl, Reliability};

use crate::{
    self as zenoh,
    api::{
        encoding::Encoding,
        info::{Link, LinkEvent, Transport, TransportEvent},
        key_expr::KeyExpr,
        publisher::Priority,
        queryable::Query,
        sample::{Locality, SampleKind},
        session::WeakSession,
    },
    handlers::Callback,
    session::SessionClosedError,
};

#[cfg(feature = "internal")]
pub static KE_AT: &keyexpr = ke!("@");
#[cfg(not(feature = "internal"))]
static KE_AT: &keyexpr = ke!("@");
#[cfg(feature = "internal")]
pub static KE_ADV_PREFIX: &keyexpr = ke!("@adv");
#[cfg(not(feature = "internal"))]
static KE_ADV_PREFIX: &keyexpr = ke!("@adv");
#[cfg(feature = "internal")]
pub static KE_PUB: &keyexpr = ke!("pub");
#[cfg(not(feature = "internal"))]
static KE_PUB: &keyexpr = ke!("pub");
#[cfg(feature = "internal")]
pub static KE_SUB: &keyexpr = ke!("sub");
#[cfg(feature = "internal")]
pub static KE_EMPTY: &keyexpr = ke!("_");
#[cfg(not(feature = "internal"))]
static KE_EMPTY: &keyexpr = ke!("_");
#[cfg(feature = "internal")]
pub static KE_STAR: &keyexpr = ke!("*");
#[cfg(feature = "internal")]
pub static KE_STARSTAR: &keyexpr = ke!("**");
#[cfg(not(feature = "internal"))]
static KE_STARSTAR: &keyexpr = ke!("**");

static KE_SESSION: &keyexpr = ke!("session");
static KE_TRANSPORT_UNICAST: &keyexpr = ke!("transport/unicast");
static KE_TRANSPORT_MULTICAST: &keyexpr = ke!("transport/multicast");
static KE_LINK: &keyexpr = ke!("link");

// JSON structures for making adminspace independent of internal structures
#[derive(serde::Serialize)]
struct TransportJson {
    zid: ZenohId,
    whatami: WhatAmI,
    is_qos: bool,
    #[cfg(feature = "shared-memory")]
    is_shm: bool,
}

impl From<Transport> for TransportJson {
    fn from(transport: Transport) -> Self {
        Self {
            zid: transport.zid,
            whatami: transport.whatami,
            is_qos: transport.is_qos,
            #[cfg(feature = "shared-memory")]
            is_shm: transport.is_shm,
        }
    }
}

#[derive(serde::Serialize)]
struct PrioritiesJson {
    start: zenoh_protocol::core::Priority,
    end: zenoh_protocol::core::Priority,
}

impl From<(u8, u8)> for PrioritiesJson {
    fn from(priorities: (u8, u8)) -> Self {
        Self {
            start: priorities.0.try_into().unwrap_or_default(),
            end: priorities.1.try_into().unwrap_or_default(),
        }
    }
}

#[derive(serde::Serialize)]
struct LinkJson {
    src: Locator,
    dst: Locator,
    group: Option<Locator>,
    mtu: u16,
    is_streamed: bool,
    interfaces: Vec<String>,
    auth_identifier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    priorities: Option<PrioritiesJson>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reliability: Option<Reliability>,
}

impl From<Link> for LinkJson {
    fn from(link: Link) -> Self {
        Self {
            src: link.src,
            dst: link.dst,
            group: link.group,
            mtu: link.mtu,
            is_streamed: link.is_streamed,
            interfaces: link.interfaces,
            auth_identifier: link.auth_identifier,
            priorities: link.priorities.map(PrioritiesJson::from),
            reliability: link.reliability,
        }
    }
}

fn ke_prefix(own_zid: &keyexpr) -> OwnedKeyExpr {
    KE_AT / own_zid / KE_SESSION
}

fn ke_adv_prefix(own_zid: &keyexpr) -> OwnedKeyExpr {
    KE_ADV_PREFIX / KE_PUB / own_zid / KE_EMPTY / KE_EMPTY / KE_AT / KE_AT / own_zid / KE_SESSION
}

fn ke_transport(transport: &Transport) -> OwnedKeyExpr {
    ke_transport_of(&transport.zid, transport.is_multicast)
}

fn ke_transport_of(zid: &ZenohId, is_multicast: bool) -> OwnedKeyExpr {
    if is_multicast {
        KE_TRANSPORT_MULTICAST / &zid.into_keyexpr()
    } else {
        KE_TRANSPORT_UNICAST / &zid.into_keyexpr()
    }
}

/// The key of the transport of a link. A link of a multicast transport has a group locator,
/// and a link of a unicast transport has none (`zenoh_link::Link::new_multicast` and
/// `zenoh_link::Link::new_unicast`).
fn ke_transport_of_link(link: &Link) -> OwnedKeyExpr {
    ke_transport_of(&link.zid, link.group.is_some())
}

fn ke_link(link: &Link) -> OwnedKeyExpr {
    let mut s = DefaultHasher::new();
    link.hash(&mut s);
    let link_hash = s.finish().to_string();
    // link_hash is number, no disallowed characters, it is safe to use unchecked
    let link_key = unsafe { keyexpr::from_str_unchecked(&link_hash) };
    KE_LINK / link_key
}

pub(crate) fn init(session: WeakSession) {
    // Normal adminspace queryable
    let own_zid = session.zid().into_keyexpr();
    let prefix = ke_prefix(&own_zid);
    let _admin_qabl = session.declare_queryable_inner(
        &KeyExpr::from(&prefix / KE_STARSTAR),
        true,
        Locality::SessionLocal,
        Callback::from({
            let session = session.clone();
            move |q| on_admin_query(&session, &prefix, &prefix, q)
        }),
        None,
    );

    // Queryable simulating advanced publisher to allow advanced subscriber to receive historical data
    let prefix = ke_prefix(&own_zid);
    let adv_prefix = ke_adv_prefix(&own_zid);
    let _admin_adv_qabl = session.declare_queryable_inner(
        &KeyExpr::from(&adv_prefix / KE_STARSTAR),
        true,
        Locality::SessionLocal,
        Callback::from({
            let session = session.clone();
            move |q| on_admin_query(&session, &adv_prefix, &prefix, q)
        }),
        None,
    );

    // Subscribe to transport events and publish them to the adminspace
    // key "@/<own_zid>/session/transport/<unicast|multicast>/<peer_zid>"
    let callback = Callback::from({
        let session = session.clone();
        let own_zid = session.zid().into_keyexpr();
        move |event: TransportEvent| {
            let key_expr = ke_prefix(&own_zid) / &ke_transport(&event.transport);
            let key_expr = KeyExpr::from(key_expr);
            tracing::trace!(
                "Publishing transport event: {:?} : {:?} on {}",
                &event.kind,
                &event.transport,
                key_expr
            );
            let payload = match &event.kind {
                SampleKind::Put => {
                    let json = TransportJson::from(event.transport);
                    serde_json::to_vec(&json).unwrap_or_default()
                }
                SampleKind::Delete => Vec::new(),
            };
            if let Err(e) = session.resolve_put(
                &key_expr,
                payload.into(),
                event.kind,
                Encoding::APPLICATION_JSON,
                CongestionControl::default(),
                Priority::default(),
                false,
                Locality::SessionLocal,
                #[cfg(feature = "unstable")]
                Reliability::default(),
                None,
                #[cfg(feature = "unstable")]
                None,
                None,
                #[cfg(feature = "unstable")]
                None,
            ) {
                if e.downcast_ref::<SessionClosedError>().is_none() {
                    tracing::error!("Unable to publish transport event: {}", e);
                }
            }
        }
    });
    if let Err(e) = session.declare_transport_events_listener_inner(callback, false, None) {
        tracing::error!("Unable to subscribe to transport events: {}", e);
    }

    // Subscribe to link events and publish them to the adminspace
    // key "@/<own_zid>/session/transport/<unicast|multicast>/<peer_zid>/link/<link_hash>"
    // The key comes from the link alone: the callback runs on a thread of a zenoh runtime, and
    // a wait there for the transports of the runtime can hold that thread while the task that
    // holds the transports needs it.
    let callback = Callback::from({
        let session = session.clone();
        let own_zid = session.zid().into_keyexpr();
        move |event: LinkEvent| {
            let key_expr =
                ke_prefix(&own_zid) / &ke_transport_of_link(&event.link) / &ke_link(&event.link);
            let key_expr = KeyExpr::from(key_expr);
            tracing::trace!(
                "Publishing link event: {:?} : {:?} on {}",
                &event.kind,
                &event.link,
                key_expr
            );
            let payload = match &event.kind {
                SampleKind::Put => {
                    serde_json::to_vec(&LinkJson::from(event.link)).unwrap_or_default()
                }
                SampleKind::Delete => Vec::new(),
            };
            if let Err(e) = session.resolve_put(
                &key_expr,
                payload.into(),
                event.kind,
                Encoding::APPLICATION_JSON,
                CongestionControl::default(),
                Priority::default(),
                false,
                Locality::SessionLocal,
                #[cfg(feature = "unstable")]
                Reliability::default(),
                None,
                #[cfg(feature = "unstable")]
                None,
                None,
                #[cfg(feature = "unstable")]
                None,
            ) {
                if e.downcast_ref::<SessionClosedError>().is_none() {
                    tracing::error!("Unable to publish link event: {}", e);
                }
            }
        }
    });
    if let Err(e) = session.declare_transport_links_listener_inner(callback, false, None, None) {
        tracing::error!("Unable to subscribe to link events: {}", e);
    }
}

fn reply<T: serde::Serialize>(
    match_prefix: &keyexpr,
    reply_prefix: &keyexpr,
    key: &keyexpr,
    query: &Query,
    payload: &T,
) {
    let match_keyexpr = match_prefix / key;
    if query.key_expr().intersects(&match_keyexpr) {
        let reply_keyexpr = reply_prefix / key;
        match serde_json::to_vec(payload) {
            Ok(bytes) => {
                let _ = query
                    .reply(reply_keyexpr, bytes)
                    .encoding(Encoding::APPLICATION_JSON)
                    .wait();
            }
            Err(e) => tracing::debug!("Admin query error: {}", e),
        }
    }
}

pub(crate) fn on_admin_query(
    session: &WeakSession,
    match_prefix: &keyexpr,
    reply_prefix: &keyexpr,
    query: Query,
) {
    for transport in session.runtime().get_transports() {
        let ke_transport = ke_transport(&transport);
        let transport_json = TransportJson::from(transport.clone());
        reply(
            match_prefix,
            reply_prefix,
            &ke_transport,
            &query,
            &transport_json,
        );
        for link in session.runtime().get_links(Some(&transport)) {
            let ke_link = &ke_transport / &ke_link(&link);
            let link_json = LinkJson::from(link);
            reply(match_prefix, reply_prefix, &ke_link, &query, &link_json);
        }
    }
}

#[cfg(all(test, feature = "test", feature = "transport_tcp"))]
mod tests {
    use zenoh_config::{Config, ZenohId};
    use zenoh_protocol::core::ZenohIdProto;

    use crate::{
        api::{info::LinkEvent, session::Session},
        handlers::Callback,
        sample::SampleKind,
    };

    async fn open_peer(endpoints_key: &str, endpoints: &str) -> Session {
        let mut config = Config::default();
        config.insert_json5("mode", r#""peer""#).unwrap();
        config
            .insert_json5("scouting/multicast/enabled", "false")
            .unwrap();
        config.insert_json5(endpoints_key, endpoints).unwrap();
        crate::open(config).await.unwrap()
    }

    /// Waits until `session` has a link to the peer `peer`.
    async fn wait_for_link(session: &Session, peer: ZenohId) {
        let (sender, receiver) = flume::unbounded();
        let _listener = session
            .declare_transport_links_listener_inner(
                Callback::from(move |event: LinkEvent| {
                    let _ = sender.send(event);
                }),
                true,
                None,
                None,
            )
            .unwrap();
        while let Ok(event) = receiver.recv_async().await {
            if event.kind == SampleKind::Put && event.link.zid == peer {
                return;
            }
        }
        panic!("the link events of the session ended before a link to {peer}");
    }

    /// The admin space publishes a link event while the map of the transports of the runtime is
    /// locked: a burst of link events must not take the threads of a zenoh runtime while the task
    /// that holds the map needs one. The test sends the event on a thread of a tokio runtime,
    /// where a wait for the lock panics ("Cannot block the current thread from within a runtime")
    /// and does not block for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn admin_space_publishes_a_link_event_while_the_transport_map_is_locked() {
        zenoh_util::init_log_from_env_or("error");

        let listener = open_peer("listen/endpoints", r#"["tcp/127.0.0.1:0"]"#).await;
        let locator = listener.runtime().get_locators()[0].to_string();
        let connector = open_peer("connect/endpoints", &format!(r#"["{locator}"]"#)).await;
        wait_for_link(&listener, connector.zid()).await;

        let manager = listener.runtime().static_runtime().unwrap().manager();
        let connector_zid: ZenohIdProto = connector.zid().into();
        let link = manager
            .get_transport_unicast(&connector_zid)
            .await
            .unwrap()
            .get_links()
            .unwrap()
            .remove(0);
        let link_events = listener
            .declare_subscriber(format!(
                "@/{}/session/transport/unicast/{}/link/*",
                listener.zid(),
                connector.zid()
            ))
            .await
            .unwrap();

        let transports = manager.lock_transports_unicast().await;
        listener.broadcast_link_event(SampleKind::Put, connector_zid, &link, false, false);
        let sample = link_events
            .try_recv()
            .unwrap()
            .expect("the admin space publishes the link event at once");
        drop(transports);

        assert_eq!(sample.kind(), SampleKind::Put);
        connector.close().await.unwrap();
        listener.close().await.unwrap();
    }
}
