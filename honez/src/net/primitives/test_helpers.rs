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

//! Helpers for the tests that send declarations to the faces.

use honez_protocol::network::{
    declare::{self, DeclareBody, DeclareToken},
    Declare,
};

use crate::net::routing::RoutingContext;

/// A declaration of the token `id`.
pub(crate) fn token_declaration(id: u32) -> RoutingContext<Declare> {
    RoutingContext::new(Declare {
        interest_id: None,
        ext_qos: declare::ext::QoSType::DECLARE,
        ext_tstamp: None,
        ext_nodeid: declare::ext::NodeIdType::DEFAULT,
        body: DeclareBody::DeclareToken(DeclareToken {
            id,
            wire_expr: "test".into(),
        }),
    })
}

/// The id of the token of `declare`.
pub(crate) fn token_id(declare: &Declare) -> u32 {
    match &declare.body {
        DeclareBody::DeclareToken(token) => token.id,
        body => panic!("the test sends token declarations only, not {body:?}"),
    }
}

#[cfg(feature = "test")]
pub(crate) use mock_transport::mux_with;

#[cfg(feature = "test")]
mod mock_transport {
    use std::sync::{Arc, OnceLock, Weak};

    use honez_protocol::{
        core::{WhatAmI, ZenohIdProto},
        network::NetworkMessage,
    };
    use honez_transport::unicast::test_helpers::mock_transport_unicast;

    use crate::net::{primitives::Mux, routing::interceptor::InterceptorsChain};

    /// A [`Mux`] on a mock transport that gives each message it gets to `on_schedule`. The second
    /// value keeps the transport open.
    pub(crate) fn mux_with(
        on_schedule: impl Fn(&Mux, NetworkMessage) + Send + Sync + 'static,
    ) -> (Arc<Mux>, impl Sized) {
        let mux_of_transport = Arc::new(OnceLock::<Weak<Mux>>::new());
        let mux_to_read = mux_of_transport.clone();
        let (transport, transport_guard) = mock_transport_unicast(
            ZenohIdProto::rand(),
            WhatAmI::Peer,
            Arc::new(move |msg| {
                let mux = mux_to_read.get().and_then(Weak::upgrade).unwrap();
                on_schedule(&mux, msg);
            }),
        );
        let mux = Arc::new(Mux::new(transport, InterceptorsChain::empty()));
        assert!(mux_of_transport.set(Arc::downgrade(&mux)).is_ok());
        (mux, transport_guard)
    }
}
