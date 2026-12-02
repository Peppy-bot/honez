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

//! `Primitives::send_interest` gives the tokens that the local routing tables
//! match to the session before it returns, and the `DeclareFinal` of a remote
//! face comes on another thread. These tests put the two in each order by
//! construction: primitives in place of the routing tables send the messages of
//! the race to the session from `send_interest`.

use std::{
    any::Any,
    sync::{Arc, Mutex},
    time::Duration,
};

use honez_core::ztimeout;
use honez_protocol::{
    core::{Reliability, WireExpr},
    network::{
        declare::{self, DeclareBody, DeclareFinal, DeclareToken},
        interest::InterestId,
        Declare, Interest, Push, Request, Response, ResponseFinal,
    },
};

use crate::{
    api::{handlers::FifoChannelHandler, query::Reply, session::WeakSession},
    net::primitives::Primitives,
    Config, Session,
};

const TIMEOUT: Duration = Duration::from_secs(60);

/// Longer than the test: a query that ends did not end at its timeout.
const QUERY_TIMEOUT: Duration = Duration::from_secs(3600);

const TOKEN: &str = "test/liveliness_query/token";

/// What `send_interest` sends to the session, in this order.
#[derive(Clone, Copy)]
enum Answer {
    /// The `DeclareFinal` of a remote face, then the token of the local tables.
    FinalThenLocalToken,
    /// The token of the local tables only: the `DeclareFinal` comes later.
    LocalToken,
}

struct RacePrimitives {
    session: WeakSession,
    answer: Answer,
    interest_id: Mutex<Option<InterestId>>,
}

impl RacePrimitives {
    fn declare(&self, interest_id: InterestId, body: DeclareBody) {
        self.session.send_declare(&mut Declare {
            interest_id: Some(interest_id),
            ext_qos: declare::ext::QoSType::DECLARE,
            ext_tstamp: None,
            ext_nodeid: declare::ext::NodeIdType::DEFAULT,
            body,
        });
    }

    fn declare_final(&self, interest_id: InterestId) {
        self.declare(interest_id, DeclareBody::DeclareFinal(DeclareFinal));
    }

    fn declare_local_token(&self, interest_id: InterestId) {
        self.declare(
            interest_id,
            DeclareBody::DeclareToken(DeclareToken {
                id: 0,
                wire_expr: WireExpr::from(TOKEN).to_owned(),
            }),
        );
    }

    fn interest_id(&self) -> InterestId {
        self.interest_id
            .lock()
            .unwrap()
            .expect("the query sent its interest")
    }
}

impl Primitives for RacePrimitives {
    fn send_interest(&self, msg: &mut Interest) {
        *self.interest_id.lock().unwrap() = Some(msg.id);
        match self.answer {
            Answer::FinalThenLocalToken => {
                self.declare_final(msg.id);
                self.declare_local_token(msg.id);
            }
            Answer::LocalToken => self.declare_local_token(msg.id),
        }
    }

    fn send_declare(&self, _msg: &mut Declare) {}

    fn send_push(&self, _msg: &mut Push, _reliability: Reliability) {}

    fn send_push_consume(&self, _msg: &mut Push, _reliability: Reliability, _consume: bool) {}

    fn send_request(&self, _msg: &mut Request) {}

    fn send_response(&self, _msg: &mut Response) {}

    fn send_response_final(&self, _msg: &mut ResponseFinal) {}

    fn send_close(&self) {}

    fn as_any(&self) -> &dyn Any {
        self
    }
}

async fn session_with(answer: Answer) -> (Session, Arc<RacePrimitives>) {
    let session = ztimeout!(crate::open(Config::default())).unwrap();
    let primitives = Arc::new(RacePrimitives {
        session: session.downgrade(),
        answer,
        interest_id: Mutex::new(None),
    });
    session.replace_primitives(primitives.clone());
    (session, primitives)
}

/// Every reply of the query, once the query ended.
async fn replies_of(replies: FifoChannelHandler<Reply>) -> Vec<String> {
    let mut keys = vec![];
    while let Ok(reply) = ztimeout!(replies.recv_async()) {
        keys.push(reply.result().unwrap().key_expr().to_string());
    }
    keys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn liveliness_get_keeps_a_local_token_that_comes_after_the_remote_final() {
    let (session, _primitives) = session_with(Answer::FinalThenLocalToken).await;

    let replies = ztimeout!(session.liveliness().get(TOKEN).timeout(QUERY_TIMEOUT)).unwrap();

    assert_eq!(replies_of(replies).await, vec![TOKEN.to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn liveliness_get_ends_at_a_remote_final_that_comes_after_send_interest() {
    let (session, primitives) = session_with(Answer::LocalToken).await;

    let replies = ztimeout!(session.liveliness().get(TOKEN).timeout(QUERY_TIMEOUT)).unwrap();
    primitives.declare_final(primitives.interest_id());

    assert_eq!(replies_of(replies).await, vec![TOKEN.to_string()]);
}
