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

//! A node sends its entities to a new transport face on the thread that opens
//! the transport. Another thread can undeclare one of these entities at the
//! same time, and a remote node that gets the undeclaration before the
//! declaration drops the first and keeps the entity of the second. The routing
//! tables compute each declaration and each undeclaration with `ctrl_lock`
//! held, so the declarations of a new face must go to its transport before
//! that lock is released. This test reads the lock at the time such a
//! declaration goes to the transport.
#![cfg(feature = "internal")]

use std::{
    any::Any,
    str::FromStr,
    sync::{Arc, OnceLock, TryLockError},
    time::Duration,
};

use honez_config::{Config, ZenohId};
use honez_core::ztimeout;
use honez_keyexpr::keyexpr;
use honez_protocol::network::{declare::DeclareBody, NetworkBodyMut, NetworkMessageMut};
use honez_transport::{multicast::TransportMulticast, unicast::TransportUnicast};

use crate::{
    config::WhatAmI,
    net::routing::{dispatcher::tables::TablesLock, interceptor::*},
    open,
};

const TIMEOUT: Duration = Duration::from_secs(60);

const TOKEN: &str = "test/new_face_declarations/token";

/// Tells, for each token declaration that goes to a transport, if `ctrl_lock` is held.
#[derive(Clone)]
struct TokenDeclarationProbe {
    tables: Arc<OnceLock<Arc<TablesLock>>>,
    ctrl_lock_held: flume::Sender<bool>,
}

impl InterceptorFactoryTrait for TokenDeclarationProbe {
    fn new_transport_unicast(
        &self,
        _transport: &TransportUnicast,
    ) -> (Option<IngressInterceptor>, Option<EgressInterceptor>) {
        (None, Some(Box::new(self.clone())))
    }

    fn new_transport_multicast(
        &self,
        _transport: &TransportMulticast,
    ) -> Option<EgressInterceptor> {
        None
    }

    fn new_peer_multicast(&self, _transport: &TransportMulticast) -> Option<IngressInterceptor> {
        None
    }
}

impl InterceptorTrait for TokenDeclarationProbe {
    fn compute_keyexpr_cache(&self, _key_expr: &keyexpr) -> Option<Box<dyn Any + Send + Sync>> {
        None
    }

    fn intercept(&self, msg: &mut NetworkMessageMut, _ctx: &mut dyn InterceptorContext) -> bool {
        let NetworkBodyMut::Declare(declare) = &msg.body else {
            return true;
        };
        if !matches!(declare.body, DeclareBody::DeclareToken(_)) {
            return true;
        }
        let tables = self.tables.get().expect("the test gave the tables");
        let ctrl_lock_held = matches!(tables.ctrl_lock.try_lock(), Err(TryLockError::WouldBlock));
        // The test reads the first value only, and then drops the receiver.
        let _ = self.ctrl_lock_held.send(ctrl_lock_held);
        true
    }
}

fn peer_config() -> Config {
    let mut config = Config::default();
    config.set_mode(Some(WhatAmI::Peer)).unwrap();
    config.scouting.multicast.set_enabled(Some(false)).unwrap();
    config
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_face_gets_its_declarations_with_ctrl_lock_held() {
    let zid = ZenohId::from_str("f335").unwrap();
    let (ctrl_lock_held, token_declarations) = flume::unbounded();
    let probe = TokenDeclarationProbe {
        tables: Arc::new(OnceLock::new()),
        ctrl_lock_held,
    };
    let factory = probe.clone();
    crate::net::routing::interceptor::tests::ID_TO_INTERCEPTOR_FACTORIES
        .lock()
        .unwrap()
        .insert(
            zid,
            Box::new(move || vec![Box::new(factory.clone()) as InterceptorFactory]),
        );

    let mut config = peer_config();
    config.set_id(Some(zid)).unwrap();
    config
        .listen
        .endpoints
        .set(vec!["tcp/127.0.0.1:0".parse().unwrap()])
        .unwrap();
    let peer = ztimeout!(open(config)).unwrap();
    let runtime = peer.static_runtime().unwrap();
    assert!(probe.tables.set(runtime.router().tables.clone()).is_ok());
    let _token = ztimeout!(peer.liveliness().declare_token(TOKEN)).unwrap();

    // The new face of `peer` for this node gets the token when `peer` creates the face.
    let locator = runtime.get_locators().pop().expect("the peer listens");
    let mut config = peer_config();
    config
        .connect
        .endpoints
        .set(vec![locator.to_endpoint().into()])
        .unwrap();
    let _remote = ztimeout!(open(config)).unwrap();

    let ctrl_lock_held = ztimeout!(token_declarations.recv_async()).unwrap();
    assert!(
        ctrl_lock_held,
        "another thread can send the undeclaration of the token before this declaration"
    );
}
