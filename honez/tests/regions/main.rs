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

#![cfg(feature = "internal")]

#[cfg(feature = "unstable")]
mod gossip;
#[cfg(feature = "unstable")]
mod scenario1;
#[cfg(feature = "unstable")]
mod scenario2;
#[cfg(feature = "unstable")]
mod scenario3;
#[cfg(feature = "unstable")]
mod scenario4;
#[cfg(feature = "unstable")]
mod scenario5;
#[cfg(feature = "unstable")]
mod scenario6;
#[cfg(feature = "unstable")]
mod scenario7;
#[cfg(feature = "unstable")]
mod scenario8;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use itertools::Itertools;
use honez::{
    handlers::{Callback, CallbackParameter, IntoHandler},
    sample::{Sample, SampleKind},
    Session,
};
use honez_config::WhatAmI;
use honez_core::ztimeout;
use honez_test::get_free_udp_port;

const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
pub struct Node {
    c: honez::Config,
}

impl Node {
    pub fn new(mode: WhatAmI, id: &str) -> Self {
        let mut c = honez::Config::default();
        c.insert_json5("mode", &format!("\"{mode}\"")).unwrap();
        c.insert_json5("id", &format!("\"{id}\"")).unwrap();
        match mode {
            WhatAmI::Router => c
                .insert_json5("listen/endpoints", "[\"tcp/0.0.0.0:7447\"]")
                .unwrap(),
            WhatAmI::Peer => c
                .insert_json5("listen/endpoints", "[\"tcp/0.0.0.0:0\"]")
                .unwrap(),
            _ => (),
        }
        c.insert_json5("scouting/multicast/enabled", "false")
            .unwrap();
        c.insert_json5("adminspace/enabled", "true").unwrap();
        c.insert_json5("timestamping/enabled", "true").unwrap();
        Node { c }
    }

    pub fn insert(mut self, key: &str, value: &str) -> Self {
        self.c.insert_json5(key, value).unwrap();
        self
    }

    pub fn listen(self, listen: &str) -> Self {
        self.insert("listen/endpoints", &format!("[\"{listen}\"]"))
    }

    pub fn connect(self, connect: &[&str]) -> Self {
        self.insert("connect/endpoints", &format!("{connect:?}"))
    }

    pub fn endpoints(self, listen: &str, connect: &[&str]) -> Self {
        self.listen(listen).connect(connect)
    }

    /// Enables the multicast scouting on the group of `address` (`<group>:<port>`), with the port
    /// that [`held_multicast_address`] gives for `address`.
    pub fn multicast(self, address: &str) -> Self {
        let address = held_multicast_address(address);
        self.insert("scouting/multicast/enabled", "true")
            .insert("scouting/multicast/address", &format!("\"{address}\""))
    }

    pub fn gateway<S>(self, conf: S) -> Self
    where
        S: AsRef<str>,
    {
        self.insert("gateway", conf.as_ref())
    }

    pub fn region(self, name: &str) -> Self {
        self.insert("region_name", &format!("{name:?}"))
    }

    pub async fn open(self) -> Session {
        ztimeout!(honez::open(self.c)).unwrap()
    }
}

/// Waits until each gateway knows each link between a gateway and a node of its south region.
///
/// Only the primary gateway of a node forwards the data and the queries of that node between
/// the regions. The primary gateway is the gateway with the highest ZID of the gateways that have
/// a link with the node. A gateway learns the links of a node from the linkstate of the region,
/// which comes some time after the transports open. Until then, more than one gateway can take
/// itself for the primary gateway, and a sample or a query then crosses the regions more than
/// once.
pub async fn wait_for_gateways(gateways: &[&Session], nodes: &[&Session]) {
    let links = gateways
        .iter()
        .cartesian_product(nodes)
        .map(|(gateway, node)| link(&gateway.zid().to_string(), &node.zid().to_string()))
        .collect::<HashSet<_>>();

    for gateway in gateways {
        ztimeout!(async {
            while !links.is_subset(&linkstate_links(gateway).await) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }
}

/// Returns the links of the linkstate networks of `session`, which its admin space gives in the
/// DOT format.
async fn linkstate_links(session: &Session) -> HashSet<(String, String)> {
    let node = regex::Regex::new(r#"^\s*(\d+) \[ label = "(\w+)" \]$"#).unwrap();
    let edge = regex::Regex::new(r"^\s*(\d+) -- (\d+) ").unwrap();

    let replies = session
        .get(format!("@/{}/*/linkstate/**", session.zid()))
        .await
        .unwrap();

    let mut links = HashSet::new();
    while let Ok(reply) = replies.recv_async().await {
        let sample = reply.result().unwrap();
        let dot = sample.payload().try_to_string().unwrap();
        let zids = dot
            .lines()
            .filter_map(|line| node.captures(line))
            .map(|node| (node[1].to_string(), node[2].to_string()))
            .collect::<HashMap<_, _>>();
        links.extend(
            dot.lines()
                .filter_map(|line| edge.captures(line))
                .map(|edge| link(&zids[&edge[1]], &zids[&edge[2]])),
        );
    }
    links
}

/// Returns a link in the form that does not depend on the order of its two nodes.
fn link(zid: &str, other_zid: &str) -> (String, String) {
    let (first, second) = if zid <= other_zid {
        (zid, other_zid)
    } else {
        (other_zid, zid)
    };
    (first.to_string(), second.to_string())
}

/// Returns the routers that `session` knows as the sources of the entities of `kind`
/// (`subscriber` or `queryable`) on `keyexpr`, which its admin space gives.
pub async fn router_sources(session: &Session, kind: &str, keyexpr: &str) -> HashSet<String> {
    let replies = session
        .get(format!("@/{}/router/{kind}/{keyexpr}", session.zid()))
        .await
        .unwrap();
    let reply = ztimeout!(replies.recv_async()).unwrap();
    let sample = reply.result().unwrap();
    let sources: serde_json::Value = serde_json::from_slice(&sample.payload().to_bytes()).unwrap();

    sources["routers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|router| router.as_str().unwrap().to_string())
        .collect()
}

/// Returns the multicast address that the nodes of this process use for `address`
/// (`<group>:<port>`): the group of `address`, and a port that [`get_free_udp_port`] holds for
/// this process. Each call with the same `address` gives the same address.
///
/// The port of `address` names the scouting group of a region in a test. The nodes of another
/// test process do not use the held port, so they do not find the nodes of the region. This is
/// also true for the same test in a second test run on the host, which has the same groups and
/// the same ZIDs.
fn held_multicast_address(address: &str) -> String {
    static HELD_ADDRESSES: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());

    let (group, _) = address
        .rsplit_once(':')
        .expect("a multicast address is <group>:<port>");
    HELD_ADDRESSES
        .lock()
        .unwrap()
        .entry(address.to_string())
        .or_insert_with(|| format!("{group}:{}", get_free_udp_port()))
        .clone()
}

#[macro_export]
macro_rules! loc {
    ($session:expr) => {
        ztimeout!($session.info().locators())
            .into_iter()
            .fold(None, |accu, item| match accu {
                None => Some(item),
                Some(loc) => {
                    // Select IPv4 locators prior to IPv6 locators for github CI
                    if loc.as_str().contains("[") {
                        Some(item)
                    } else {
                        Some(loc)
                    }
                }
            })
            .unwrap()
            .as_str()
    };
}

#[macro_export]
macro_rules! count {
    ($storage:expr, $($span:ident{$($k:ident=$v:expr )*}:)* $($p:literal $(,)?)* ) => {
        $storage.all_events().filter(|e| {
            $(
                let span_name = stringify!($span);
                let mut found = false;
                let mut parent = e.parent();
                while let Some(span) = parent {
                    if span.metadata().name() == span_name {
                        $(
                            let key = stringify!($k);
                            if !span.value(key).is_some_and(|v|
                                    v.as_str().is_some_and(|v| v == $v || ($v.ends_with("...") && v.starts_with(&$v[0..$v.len()-3])))
                                    || v.as_debug_str().is_some_and(|v| v == $v || ($v.ends_with("...") && v.starts_with(&$v[0..$v.len()-3])))
                            ) {
                                parent = span.parent();
                                continue
                            }
                        )*
                        found = true;
                        break;
                    }
                    parent = span.parent();
                }

                if !found {
                    return false
                }
            )*

            e.message().is_some_and(|m| {
                true
                    $(&&  m.contains($p))*
            })
        })
        .count()
    }
}

#[macro_export]
macro_rules! json {
    ($($json:tt)+) => {
        serde_json::json!($($json)+).to_string()
    }
}

#[macro_export]
macro_rules! skip_fmt {
    ($($code:tt)+) => {
        $($code)+
    }
}

pub fn unbounded_sink() -> UnboundedSinkHandler {
    UnboundedSinkHandler
}

#[derive(Debug)]
pub struct UnboundedSinkHandler;

impl<T> IntoHandler<T> for UnboundedSinkHandler
where
    T: CallbackParameter + Send + Sync,
{
    type Handler = UnboundedSink<T>;

    fn into_handler(self) -> (Callback<T>, Self::Handler) {
        let buffer = Arc::new(RwLock::new(Vec::new()));
        let callback = {
            let buffer = buffer.clone();
            Callback::new(Arc::new(move |value| {
                let mut guard = buffer.write().unwrap();
                guard.push(value);
            }))
        };
        let handler = UnboundedSink(buffer);
        (callback, handler)
    }
}

#[derive(Debug)]
pub struct UnboundedSink<T>(Arc<RwLock<Vec<T>>>);

impl<T> UnboundedSink<T> {
    pub fn count_by<F>(&self, pred: F) -> usize
    where
        F: Fn(&T) -> bool,
    {
        let guard = self.0.read().unwrap();
        guard.iter().filter(|value| pred(value)).count()
    }
}

impl UnboundedSink<Sample> {
    pub fn count_unique_by_keyexpr(&self, kind: SampleKind) -> usize {
        let guard = self.0.read().unwrap();
        guard
            .iter()
            .filter(|s| s.kind() == kind)
            .unique_by(|s| s.key_expr())
            .count()
    }

    pub fn count_unique_by_payload(&self, kind: SampleKind) -> usize {
        let guard = self.0.read().unwrap();
        guard
            .iter()
            .filter(|s| s.kind() == kind)
            .unique_by(|s| s.payload().to_bytes())
            .count()
    }

    pub fn unique_timestamps(&self) -> bool {
        let guard = self.0.read().unwrap();
        guard.iter().filter_map(|s| s.timestamp()).all_unique()
    }
}

pub mod predicates_ext {
    use std::fmt::Display;

    use predicates::{
        ord::eq, prelude::PredicateBooleanExt, reflection::PredicateReflection, Predicate,
    };
    use tracing_capture::{
        predicates::{ancestor, field, name, IntoFieldPredicate},
        Captured,
    };
    use tracing_tunnel::TracedValue;

    pub fn register_subscriber<'a, C>(zid: &'static str, keyexpr: &'static str) -> impl Predicate<C>
    where
        C: Captured<'a>,
    {
        ancestor(
            name(eq("register_subscriber"))
                & field("self", dbg_obj_eq("north"))
                & field("res", dbg_obj_eq(keyexpr)),
        )
        .and(ancestor(name(eq("demux")) & field("zid", dbg_obj_eq(zid))))
    }

    pub fn register_queryable<'a, C>(zid: &'static str, keyexpr: &'static str) -> impl Predicate<C>
    where
        C: Captured<'a>,
    {
        ancestor(
            name(eq("register_queryable"))
                & field("self", dbg_obj_eq("north"))
                & field("res", dbg_obj_eq(keyexpr)),
        )
        .and(ancestor(name(eq("demux")) & field("zid", dbg_obj_eq(zid))))
    }

    pub fn dbg_obj_eq(matcher: &'static str) -> DebugObjectRegexPredicate {
        DebugObjectRegexPredicate {
            matcher: regex::Regex::new(&regex::escape(matcher)).unwrap(),
        }
    }

    pub fn dbg_obj_re(matcher: regex::Regex) -> DebugObjectRegexPredicate {
        DebugObjectRegexPredicate { matcher }
    }

    #[derive(Debug)]
    pub struct DebugObjectRegexPredicate {
        matcher: regex::Regex,
    }

    impl IntoFieldPredicate for DebugObjectRegexPredicate {
        type Predicate = DebugObjectRegexPredicate;

        fn into_predicate(self) -> Self::Predicate {
            self
        }
    }

    impl Display for DebugObjectRegexPredicate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{self:?}")
        }
    }

    impl PredicateReflection for DebugObjectRegexPredicate {}

    impl Predicate<TracedValue> for DebugObjectRegexPredicate {
        fn eval(&self, variable: &TracedValue) -> bool {
            match variable {
                TracedValue::Object(obj) => self.matcher.is_match(obj.as_ref()),
                _ => false,
            }
        }
    }
}
