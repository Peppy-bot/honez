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

//! Tests involving [`honez_protocol::network::declare`].

use honez_protocol::{
    core::{Bound, Region, WhatAmI, WireExpr},
    network::{
        declare::{
            common::ext::WireExprType, queryable::ext::QueryableInfoType, DeclareQueryable,
            DeclareSubscriber, DeclareToken, UndeclareQueryable, UndeclareSubscriber,
            UndeclareToken,
        },
        interest::{InterestMode, InterestOptions},
        DeclareBody, Mapping,
    },
};

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder, MockFace, RecordingPrimitives,
};
use crate::net::routing::{
    dispatcher::{resource::Resource, tables::NodeId},
    gateway::DEFAULT_NODE_ID,
};

/// Tests that the gateway doesn't propagate tokens to the source router region.
#[test]
fn test_against_invalid_token_propagation_to_source_south_router_region() {
    try_init_tracing_subscriber();

    let n = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::default_south(WhatAmI::Router), Region::Local])
        .build();

    let s = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let s_n = Connection {
        a: &s,
        b: &n,
        a2b: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .region(Region::default_south(WhatAmI::Router)),
    };

    let mut s_n = s_n.establish();
    s_n.bi_fwd();

    let ss = s.new_session();
    ss.declare_token(None, 1, "k");
    s_n.bi_fwd();

    assert!(s_n.b2a.recorder().tokens().is_empty());
}

/// Same as [`test_against_invalid_token_propagation_to_source_south_router_region`] but for north
/// router regions.
#[test]
fn test_against_invalid_token_propagation_to_source_north_router_region() {
    try_init_tracing_subscriber();

    let r0 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let r1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let r0_r1 = Connection {
        a: &r0,
        b: &r1,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    };

    let mut r0_r1 = r0_r1.establish();
    r0_r1.bi_fwd();

    let r0s = r0.new_session();
    r0s.declare_token(None, 1, "k");
    r0_r1.bi_fwd();

    assert!(r0_r1.b2a.recorder().tokens().is_empty());
}

#[test]
fn test_multiple_gateways_r2r_token_propagation_upstream() {
    try_init_tracing_subscriber();

    let g1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::default_south(WhatAmI::Router)])
        .build();
    let g0 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::default_south(WhatAmI::Router)])
        .build();
    let n = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let s = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let ss = s.new_session();

    let mut n_g1 = Connection {
        a: &n,
        b: &g1,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();

    let mut n_g0 = Connection {
        a: &n,
        b: &g0,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();

    let mut s_g1 = Connection {
        a: &s,
        b: &g1,
        a2b: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .region(Region::default_south(WhatAmI::Router)),
    }
    .establish();

    let mut s_g0 = Connection {
        a: &s,
        a2b: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
        b: &g0,
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .region(Region::default_south(WhatAmI::Router)),
    }
    .establish();

    let mut bi_fwd_all = || {
        EstablishedConnection::bi_fwd_many_unbounded([&mut n_g1, &mut n_g0, &mut s_g1, &mut s_g0])
    };

    bi_fwd_all();

    ss.declare_token(None, 1, "k");
    bi_fwd_all();

    // Only one gateway should forward the token
    assert!((n_g0.b2a.recorder().tokens().len() == 1) ^ (n_g1.b2a.recorder().tokens().len() == 1));

    // The token should not be re-propagated downstream
    assert!(s_g0.b2a.recorder().tokens().is_empty());
    assert!(s_g1.b2a.recorder().tokens().is_empty());

    assert!(n_g0.is_bi_complete());
    assert!(n_g1.is_bi_complete());
    assert!(s_g0.is_bi_complete());
    assert!(s_g1.is_bi_complete());
}

#[test]
fn test_multiple_gateways_r2r_token_propagation_downstream() {
    try_init_tracing_subscriber();

    let g1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::default_south(WhatAmI::Router)])
        .build();
    let g0 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::default_south(WhatAmI::Router)])
        .build();
    let n = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let s = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let ns = n.new_session();

    let mut n_g1 = Connection {
        a: &n,
        b: &g1,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();

    let mut n_g0 = Connection {
        a: &n,
        b: &g0,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();

    let mut s_g1 = Connection {
        a: &s,
        b: &g1,
        a2b: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .region(Region::default_south(WhatAmI::Router)),
    }
    .establish();

    let mut s_g0 = Connection {
        a: &s,
        a2b: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
        b: &g0,
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .region(Region::default_south(WhatAmI::Router)),
    }
    .establish();

    let mut bi_fwd_all = || {
        EstablishedConnection::bi_fwd_many_unbounded([&mut n_g1, &mut n_g0, &mut s_g1, &mut s_g0])
    };

    bi_fwd_all();

    ns.declare_token(None, 1, "k");
    bi_fwd_all();

    // Only one gateway should forward the token
    assert!((s_g0.b2a.recorder().tokens().len() == 1) ^ (s_g1.b2a.recorder().tokens().len() == 1));

    // The token should not be re-propagated upstream
    assert!(n_g0.b2a.recorder().tokens().is_empty());
    assert!(n_g1.b2a.recorder().tokens().is_empty());

    assert!(n_g0.is_bi_complete());
    assert!(n_g1.is_bi_complete());
    assert!(s_g0.is_bi_complete());
    assert!(s_g1.is_bi_complete());
}

#[test]
fn test_client_token_repropagation() {
    let g = HarnessBuilder::new()
        .mode(WhatAmI::Client)
        .subregions([Region::Local, Region::default_south(WhatAmI::Client)])
        .start_runtime(false)
        .build();

    let s0 = g.new_session();

    let s1 = g.new_face(
        FaceDef::default()
            .region(Region::default_south(WhatAmI::Client))
            .mode(WhatAmI::Client),
    );

    s0.declare_token(None, 1, "k/a");
    s0.declare_token(None, 2, "k/b");

    s1.declare_token(None, 1, "k/b");
    s1.declare_token(None, 2, "k/c");

    let n = g.new_face(FaceDef::default().remote_bound(Bound::South));

    assert_eq!(n.recorder().tokens().len(), 3);
}

/// Tests that queryable declaration doesn't result in undeclaration of its duplicates.
#[test]
fn test_duplicate_queryable_undeclaration() {
    try_init_tracing_subscriber();

    let g = HarnessBuilder::new()
        .mode(WhatAmI::Client)
        .subregions([Region::default_south(WhatAmI::Client)])
        .start_runtime(false)
        .build();

    let c0 = g.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(Region::default_south(WhatAmI::Client)),
    );

    c0.declare_keyexpr(None, 5, "k");

    c0.declare_queryable(
        None,
        1,
        WireExpr {
            scope: 5,
            suffix: "".into(),
            mapping: Mapping::Sender,
        },
        QueryableInfoType::DEFAULT,
    );

    c0.declare_queryable(None, 2, "k", QueryableInfoType::DEFAULT);

    c0.undeclare_queryable(1);

    let c1 = g.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(Region::default_south(WhatAmI::Client)),
    );

    c1.query(1, "k");

    assert_eq!(c0.recorder().requests().len(), 1);
}

#[test]
fn test_router_disconnect_undeclares_subscriber() {
    const KEY_EXPR: &str = "k";

    try_init_tracing_subscriber();

    let r1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let r2 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let r1s = r1.new_session();
    let r2s = r2.new_session();

    let mut r1_r2 = Connection {
        a: &r1,
        b: &r2,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();
    r1_r2.bi_fwd();

    r2s.interest(
        1,
        InterestMode::Future,
        InterestOptions::SUBSCRIBERS,
        KEY_EXPR,
    );
    r1_r2.bi_fwd();

    r1s.declare_subscriber(None, 1, KEY_EXPR);
    r1_r2.bi_fwd();

    assert_eq!(r2s.recorder().subscribers().len(), 1);
    r2s.recorder().clear();

    r1_r2.disconnect();

    assert_eq!(r2s.recorder().undeclared_subscribers().len(), 1);
}

#[test]
fn test_router_disconnect_undeclares_queryable() {
    const KEY_EXPR: &str = "k";

    try_init_tracing_subscriber();

    let r1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let r2 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let r1s = r1.new_session();
    let r2s = r2.new_session();

    let mut r1_r2 = Connection {
        a: &r1,
        b: &r2,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();
    r1_r2.bi_fwd();

    r2s.interest(
        1,
        InterestMode::Future,
        InterestOptions::QUERYABLES,
        KEY_EXPR,
    );
    r1_r2.bi_fwd();

    r1s.declare_queryable(None, 1, KEY_EXPR, QueryableInfoType::DEFAULT);
    r1_r2.bi_fwd();

    assert_eq!(r2s.recorder().queryables().len(), 1);
    r2s.recorder().clear();

    r1_r2.disconnect();

    assert_eq!(r2s.recorder().undeclared_queryables().len(), 1);
}

#[test]
fn test_router_disconnect_undeclares_token() {
    const KEY_EXPR: &str = "k";

    try_init_tracing_subscriber();

    let r1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let r2 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();

    let r1s = r1.new_session();
    let r2s = r2.new_session();

    let mut r1_r2 = Connection {
        a: &r1,
        b: &r2,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();
    r1_r2.bi_fwd();

    r2s.interest(1, InterestMode::Future, InterestOptions::TOKENS, KEY_EXPR);
    r1_r2.bi_fwd();

    r1s.declare_token(None, 1, KEY_EXPR);
    r1_r2.bi_fwd();

    assert_eq!(r2s.recorder().tokens().len(), 1);
    r2s.recorder().clear();

    r1_r2.disconnect();

    assert_eq!(r2s.recorder().undeclared_tokens().len(), 1);
}

#[derive(Debug, Clone, Copy)]
enum Entity {
    Subscriber,
    Queryable,
    Token,
}

impl Entity {
    fn declaration(self, wire_expr: WireExpr<'static>) -> DeclareBody {
        match self {
            Entity::Subscriber => {
                DeclareBody::DeclareSubscriber(DeclareSubscriber { id: 0, wire_expr })
            }
            Entity::Queryable => DeclareBody::DeclareQueryable(DeclareQueryable {
                id: 0,
                wire_expr,
                ext_info: QueryableInfoType::DEFAULT,
            }),
            Entity::Token => DeclareBody::DeclareToken(DeclareToken { id: 0, wire_expr }),
        }
    }

    fn undeclaration(self, wire_expr: WireExpr<'static>) -> DeclareBody {
        let ext_wire_expr = WireExprType { wire_expr };
        match self {
            Entity::Subscriber => DeclareBody::UndeclareSubscriber(UndeclareSubscriber {
                id: 0,
                ext_wire_expr,
            }),
            Entity::Queryable => DeclareBody::UndeclareQueryable(UndeclareQueryable {
                id: 0,
                ext_wire_expr,
            }),
            Entity::Token => DeclareBody::UndeclareToken(UndeclareToken {
                id: 0,
                ext_wire_expr,
            }),
        }
    }

    fn declarations_in(self, recorder: &RecordingPrimitives) -> usize {
        match self {
            Entity::Subscriber => recorder.subscribers().len(),
            Entity::Queryable => recorder.queryables().len(),
            Entity::Token => recorder.tokens().len(),
        }
    }

    /// Asserts that a message of `src` reaches the entity through `dst`. A token gets no message.
    fn assert_routed(self, src: &MockFace, dst: &MockFace, key_expr: &'static str) {
        match self {
            Entity::Subscriber => {
                src.put(key_expr, vec![]);
                assert_eq!(dst.recorder().pushes().len(), 1);
            }
            Entity::Queryable => {
                src.query(1, key_expr);
                assert_eq!(dst.recorder().requests().len(), 1);
            }
            Entity::Token => {}
        }
    }
}

const UNKNOWN_NODE_ID: NodeId = 7;

/// A gateway with a router in its south region, and a local session that asks for every new entity.
struct SouthRouterSetup {
    gateway: Harness,
    _south: Harness,
    connection: EstablishedConnection,
    session: MockFace,
}

impl SouthRouterSetup {
    fn new() -> Self {
        Self::with_gateway_mode(WhatAmI::Router)
    }

    fn with_gateway_mode(mode: WhatAmI) -> Self {
        try_init_tracing_subscriber();

        let gateway = HarnessBuilder::new()
            .mode(mode)
            .subregions([Region::default_south(WhatAmI::Router), Region::Local])
            .build();
        let south = HarnessBuilder::new().mode(WhatAmI::Router).build();

        let mut connection = Connection {
            a: &south,
            a2b: FaceDef::default()
                .mode(WhatAmI::Router)
                .remote_bound(Bound::South),
            b: &gateway,
            b2a: FaceDef::default()
                .mode(WhatAmI::Router)
                .region(Region::default_south(WhatAmI::Router)),
        }
        .establish();
        connection.bi_fwd();

        let session = gateway.new_session();
        session.interest(1, InterestMode::Future, InterestOptions::ALL, "**");

        Self {
            gateway,
            _south: south,
            connection,
            session,
        }
    }

    /// The face of the gateway for the south router.
    fn south_face(&self) -> &MockFace {
        &self.connection.b2a
    }

    fn has_resource(&self, key_expr: &str) -> bool {
        let tables = zread!(self.gateway.gateway.tables.tables);
        Resource::get_resource(&tables.data.root_res, key_expr).is_some()
    }
}

#[test_case::test_matrix([Entity::Subscriber, Entity::Queryable, Entity::Token])]
fn test_declaration_from_unknown_router_is_ignored(entity: Entity) {
    const KEY_EXPR: &str = "k";

    let setup = SouthRouterSetup::new();
    let (south, session) = (setup.south_face(), &setup.session);

    south.declare_from(UNKNOWN_NODE_ID, entity.declaration(KEY_EXPR.into()));

    assert_eq!(entity.declarations_in(session.recorder()), 0);
    assert!(!setup.has_resource(KEY_EXPR));

    south.declare_from(DEFAULT_NODE_ID, entity.declaration(KEY_EXPR.into()));

    assert_eq!(entity.declarations_in(session.recorder()), 1);
    entity.assert_routed(session, south, KEY_EXPR);
}

/// The router learns the routing context after it ignored the declaration, so it accepts the
/// source of the undeclaration of an entity that it never registered.
#[test_case::test_matrix([Entity::Subscriber, Entity::Queryable, Entity::Token])]
fn test_undeclaration_of_ignored_declaration_is_ignored(entity: Entity) {
    const KEY_EXPR: &str = "k";
    const EXPR_ID: u16 = 1;

    let setup = SouthRouterSetup::new();
    let (south, session) = (setup.south_face(), &setup.session);
    let wire_expr = || WireExpr {
        scope: EXPR_ID,
        suffix: "".into(),
        mapping: Mapping::Sender,
    };

    south.declare_keyexpr(None, EXPR_ID, KEY_EXPR);
    south.declare_from(UNKNOWN_NODE_ID, entity.declaration(wire_expr()));
    south.declare_from(DEFAULT_NODE_ID, entity.undeclaration(wire_expr()));

    assert_eq!(entity.declarations_in(session.recorder()), 0);

    south.declare_from(DEFAULT_NODE_ID, entity.declaration(wire_expr()));

    assert_eq!(entity.declarations_in(session.recorder()), 1);
    entity.assert_routed(session, south, KEY_EXPR);
}

/// The router ignored the declaration on `a/b`, so `a/b` is only the parent of `a/b/c` when the
/// undeclaration arrives.
#[test_case::test_matrix([Entity::Subscriber, Entity::Queryable, Entity::Token], [UNKNOWN_NODE_ID, DEFAULT_NODE_ID])]
fn test_undeclaration_of_ignored_declaration_on_parent_key_is_ignored(
    entity: Entity,
    undeclaring_node_id: NodeId,
) {
    const KEY_EXPR: &str = "a/b";

    let setup = SouthRouterSetup::new();
    let (south, session) = (setup.south_face(), &setup.session);

    south.declare_from(UNKNOWN_NODE_ID, entity.declaration(KEY_EXPR.into()));
    south.declare_keyexpr(None, 1, "a/b/c");
    south.declare_from(undeclaring_node_id, entity.undeclaration(KEY_EXPR.into()));

    assert_eq!(entity.declarations_in(session.recorder()), 0);

    south.declare_from(DEFAULT_NODE_ID, entity.declaration(KEY_EXPR.into()));

    assert_eq!(entity.declarations_in(session.recorder()), 1);
    entity.assert_routed(session, south, KEY_EXPR);
}

/// A session with a namespace undeclares a queryable on the key of the namespace, which can be only
/// the parent of the key of the queryable. The id identifies the entity.
#[test_case::test_matrix([Entity::Subscriber, Entity::Queryable, Entity::Token])]
fn test_session_undeclares_by_id_on_parent_key(entity: Entity) {
    let setup = SouthRouterSetup::new();
    let session = &setup.session;

    session.declare_from(DEFAULT_NODE_ID, entity.declaration("a/b".into()));
    assert!(setup.has_resource("a/b"));

    session.declare_from(DEFAULT_NODE_ID, entity.undeclaration("a".into()));
    assert!(!setup.has_resource("a/b"));
}

/// Two gateways with a link between them, and a south router with a link to both gateways. Each
/// of the three has a local session that asks for every token.
struct TwoGatewaysSetup {
    _nodes: [Harness; 3],
    connections: [EstablishedConnection; 3],
    sessions: [MockFace; 3],
}

impl TwoGatewaysSetup {
    /// More rounds than the messages of one declaration need to reach each node.
    const MAX_FORWARDING_ROUNDS: usize = 100;

    fn new(gateway_mode: WhatAmI) -> Self {
        try_init_tracing_subscriber();

        let south_region = Region::default_south(WhatAmI::Router);
        let gateway = |zid: &str| {
            HarnessBuilder::new()
                .mode(gateway_mode)
                .zid(zid.parse().unwrap())
                .subregions([south_region, Region::Local])
                .build()
        };
        let g0 = gateway("a0");
        let g1 = gateway("a1");
        let south = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .zid("b0".parse().unwrap())
            .subregions([Region::Local])
            .build();

        let gateway_face = FaceDef::default().mode(gateway_mode);
        let south_to = |gateway| {
            Connection {
                a: &south,
                a2b: gateway_face.remote_bound(Bound::South),
                b: gateway,
                b2a: FaceDef::default()
                    .mode(WhatAmI::Router)
                    .region(south_region),
            }
            .establish()
        };
        let connections = [
            Connection {
                a: &g0,
                a2b: gateway_face,
                b: &g1,
                b2a: gateway_face,
            }
            .establish(),
            south_to(&g0),
            south_to(&g1),
        ];

        let sessions = [&g0, &g1, &south].map(|node| node.new_session());
        for session in &sessions {
            session.interest(1, InterestMode::Future, InterestOptions::TOKENS, "**");
        }

        let mut setup = Self {
            _nodes: [g0, g1, south],
            connections,
            sessions,
        };
        setup.forward_all();
        setup
    }

    /// Forwards the messages between the nodes, and asserts that they come to an end.
    fn forward_all(&mut self) {
        EstablishedConnection::bi_fwd_many_bounded::<3, { Self::MAX_FORWARDING_ROUNDS }>(
            self.connections.each_mut(),
        );
        assert!(
            self.connections.iter().all(|c| c.is_bi_complete()),
            "the nodes still exchange messages"
        );
    }

    fn count_in_sessions<T>(
        &self,
        messages: impl Fn(&RecordingPrimitives) -> Vec<T>,
    ) -> [usize; 3] {
        self.sessions
            .each_ref()
            .map(|s| messages(s.recorder()).len())
    }
}

/// Tests that the undeclaration of a token doesn't loop through the two gateways of a region, and
/// that each session gets it once.
#[test_case::test_matrix([WhatAmI::Router, WhatAmI::Peer], [0, 1, 2])]
fn test_multiple_gateways_token_undeclaration(gateway_mode: WhatAmI, declaring_node: usize) {
    let mut setup = TwoGatewaysSetup::new(gateway_mode);

    setup.sessions[declaring_node].declare_token(None, 1, "k");
    setup.forward_all();

    assert_eq!(setup.count_in_sessions(|r| r.tokens()), [1; 3]);

    setup.sessions[declaring_node].undeclare_token(1);
    setup.forward_all();

    assert_eq!(setup.count_in_sessions(|r| r.undeclared_tokens()), [1; 3]);
}

/// Tests that a gateway sends nothing when a router undeclares a token that the gateway doesn't
/// know.
#[test_case::test_matrix([Bound::North, Bound::South])]
fn test_undeclaration_of_unknown_token_from_router_is_ignored(src: Bound) {
    const KEY_EXPR: &str = "k";

    let mut setup = SouthRouterSetup::new();
    let north = HarnessBuilder::new().mode(WhatAmI::Router).build();
    let mut north_connection = Connection {
        a: &north,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b: &setup.gateway,
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();
    EstablishedConnection::bi_fwd_many_unbounded([&mut north_connection, &mut setup.connection]);

    let faces = [&north_connection.b2a, setup.south_face(), &setup.session];
    let src_face = match src {
        Bound::North => faces[0],
        Bound::South => faces[1],
    };
    src_face.declare_from(
        DEFAULT_NODE_ID,
        Entity::Token.undeclaration(KEY_EXPR.into()),
    );

    assert_eq!(
        faces.map(|f| f.recorder().undeclared_tokens().len()),
        [0; 3]
    );
    assert!(!setup.has_resource(KEY_EXPR));
}

/// Same as [`test_undeclaration_of_unknown_token_from_router_is_ignored`] for the other nodes of a
/// south region, which declare each of their tokens to the gateway.
#[test_case::test_matrix([WhatAmI::Client, WhatAmI::Peer])]
fn test_undeclaration_of_unknown_token_from_south_is_ignored(south_mode: WhatAmI) {
    try_init_tracing_subscriber();

    let south_region = Region::default_south(south_mode);
    let gateway = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([south_region, Region::Local])
        .build();
    let south = gateway.new_face(FaceDef::default().mode(south_mode).region(south_region));
    let session = gateway.new_session();
    session.interest(1, InterestMode::Future, InterestOptions::TOKENS, "**");

    south.declare_from(DEFAULT_NODE_ID, Entity::Token.undeclaration("k".into()));

    assert!(session.recorder().undeclared_tokens().is_empty());
}

/// Tests that a gateway passes on the undeclaration of a token that it got as the answer to a
/// current interest of a session. It registers the token only if the interest is also a future
/// interest.
///
/// The south router gets neither the token nor its undeclaration.
#[test_case::test_matrix(
    [WhatAmI::Client, WhatAmI::Peer],
    [InterestMode::Current, InterestMode::CurrentFuture]
)]
fn test_undeclaration_of_current_token_is_propagated(
    gateway_mode: WhatAmI,
    interest_mode: InterestMode,
) {
    const KEY_EXPR: &str = "k";

    let setup = SouthRouterSetup::with_gateway_mode(gateway_mode);
    let north = setup
        .gateway
        .new_face(FaceDef::default().remote_bound(Bound::South));

    setup
        .session
        .interest(2, interest_mode, InterestOptions::TOKENS, "*");
    let interest_id = north.recorder().interests().last().unwrap().id;
    north.declare_token(Some(interest_id), 0, KEY_EXPR);
    north.declare_final(interest_id);

    let faces = [&setup.session, setup.south_face()];
    assert_eq!(faces.map(|f| f.recorder().tokens().len()), [1, 0]);

    north.declare_from(
        DEFAULT_NODE_ID,
        Entity::Token.undeclaration(KEY_EXPR.into()),
    );

    assert_eq!(
        faces.map(|f| f.recorder().undeclared_tokens().len()),
        [1, 0]
    );
    assert!(!setup.has_resource(KEY_EXPR));
}
