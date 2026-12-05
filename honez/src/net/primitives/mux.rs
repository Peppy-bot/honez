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
    any::Any,
    cell::OnceCell,
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock},
};

use arc_swap::ArcSwapOption;
use honez_protocol::{
    core::Reliability,
    network::{
        interest::Interest, Declare, NetworkBodyMut, NetworkMessageExt as _, NetworkMessageMut,
        Push, Request, Response, ResponseFinal,
    },
};
use honez_transport::{multicast::TransportMulticast, unicast::TransportUnicast};

use super::{EPrimitives, Primitives};
use crate::net::routing::{
    dispatcher::face::{Face, WeakFace},
    gateway::{InterceptorCacheValueType, Resource},
    interceptor::{has_interceptor, InterceptorContext, InterceptorTrait, InterceptorsChain},
    RoutingContext,
};

/// The declarations to the transport of a face, in the order in which the routing computes them.
///
/// The routing adds its declarations to the queue under `ctrl_lock`, and sends the queue after it
/// releases the lock: a push to a transport can wait for a free batch, and a push under
/// `ctrl_lock` stops the routing of each face of the node during that time. The send of the queue
/// holds the send lock of the queue, so the declarations go out in the order of the queue.
///
/// [`EPrimitives::send_declare`] pushes a declaration at once, and does not wait for the queue.
/// The routing uses it under its locks for a declaration that needs no order with the queue: the
/// key expression of [`Resource::decl_key`] goes out before each declaration that uses its id, and
/// the router hat orders its sourced declarations with its locks.
#[derive(Default)]
pub(crate) struct DeclareQueue {
    queued: Mutex<VecDeque<RoutingContext<Declare>>>,
    sending: Mutex<()>,
}

impl DeclareQueue {
    fn push(&self, declare: RoutingContext<Declare>) {
        zlock!(self.queued).push_back(declare);
    }

    /// Sends the queued declarations with `send`, in their order.
    fn send_queued(&self, mut send: impl FnMut(RoutingContext<&mut Declare>) -> bool) {
        let _sending = zlock!(self.sending);
        while let Some(declare) = self.pop() {
            declare.with_mut(&mut send);
        }
    }

    // The queue lock is released before the push, so the routing can add a declaration under
    // `ctrl_lock` while a push waits for a free batch.
    fn pop(&self) -> Option<RoutingContext<Declare>> {
        zlock!(self.queued).pop_front()
    }
}

pub struct Mux {
    pub handler: TransportUnicast,
    pub(crate) interceptor: ArcSwapOption<InterceptorsChain>,
    pub(crate) face: OnceLock<WeakFace>,
    declares: DeclareQueue,
}

impl Mux {
    pub(crate) fn new(handler: TransportUnicast, interceptor: InterceptorsChain) -> Mux {
        Mux {
            handler,
            face: OnceLock::new(),
            interceptor: ArcSwapOption::new(interceptor.into()),
            declares: DeclareQueue::default(),
        }
    }

    fn schedule_declare(&self, ctx: RoutingContext<&mut Declare>) -> bool {
        let mut msg = NetworkMessageMut {
            body: NetworkBodyMut::Declare(ctx.msg),
            reliability: Reliability::Reliable,
        };
        let mut ctx = RoutingContext {
            msg: (),
            full_expr: ctx.full_expr,
        };

        self.interceptor.load().intercept(&mut msg, &mut ctx)
            && self.handler.schedule(msg).unwrap_or(false)
    }

    #[inline(always)]
    fn can_schedule(&self, msg: &mut NetworkMessageMut) -> bool {
        if !has_interceptor(&self.interceptor) {
            return true;
        }
        match self.interceptor.load().as_ref() {
            Some(interceptor) => interceptor.intercept(
                msg,
                &mut MuxContext {
                    mux: self,
                    cache: OnceCell::new(),
                    expr: OnceCell::new(),
                },
            ),
            None => true,
        }
    }

    #[inline(always)]
    fn schedule(&self, mut msg: NetworkMessageMut) -> bool {
        self.can_schedule(&mut msg) && self.handler.schedule(msg).unwrap_or(false)
    }
}

struct MuxContext<'a> {
    mux: &'a Mux,
    cache: OnceCell<InterceptorCacheValueType>,
    expr: OnceCell<String>,
}

impl MuxContext<'_> {
    fn prefix(&self, msg: &NetworkMessageMut) -> Option<Arc<Resource>> {
        if let Some(wire_expr) = msg.wire_expr() {
            let wire_expr = wire_expr.to_owned();
            if let Some(face) = self.mux.face.get().and_then(|f| f.upgrade()) {
                let rtables = zread!(face.tables.tables);
                if let Some(prefix) = rtables
                    .data
                    .get_sent_mapping(&face.state, &wire_expr.scope, wire_expr.mapping)
                    .cloned()
                {
                    return Some(prefix);
                }
            }
        }
        None
    }
}

impl InterceptorContext for MuxContext<'_> {
    fn face(&self) -> Option<Face> {
        self.mux.face.get().and_then(|f| f.upgrade())
    }

    fn full_expr(&self, msg: &NetworkMessageMut) -> Option<&str> {
        if self.expr.get().is_none() {
            if let Some(wire_expr) = msg.wire_expr() {
                if let Some(prefix) = self.prefix(msg) {
                    self.expr
                        .set(prefix.expr().to_string() + wire_expr.suffix.as_ref())
                        .ok();
                }
            }
        }
        self.expr.get().map(|x| x.as_str())
    }
    fn get_cache(&self, msg: &NetworkMessageMut) -> Option<&Box<dyn Any + Send + Sync>> {
        if self.cache.get().is_none() && msg.wire_expr().is_some_and(|we| !we.has_suffix()) {
            if let Some(prefix) = self.prefix(msg) {
                if let Some(face) = self.mux.face.get().and_then(|f| f.upgrade()) {
                    // TODO interceptor can change between the initial load and the cache load
                    if let Some(cache) = self
                        .mux
                        .interceptor
                        .load()
                        .as_ref()
                        .and_then(|i| prefix.get_egress_cache(&face, i))
                    {
                        self.cache.set(cache).ok();
                    }
                }
            }
        }
        self.cache.get().and_then(|c| c.get_ref().as_ref())
    }
}

impl EPrimitives for Mux {
    fn send_interest(&self, ctx: RoutingContext<&mut Interest>) -> bool {
        let interest_id = ctx.msg.id;

        let mut msg = NetworkMessageMut {
            body: NetworkBodyMut::Interest(ctx.msg),
            reliability: Reliability::Reliable,
        };
        let mut ctx = RoutingContext {
            msg: (),
            full_expr: ctx.full_expr,
        };

        if self.interceptor.load().intercept(&mut msg, &mut ctx) {
            self.handler.schedule(msg).unwrap_or(false)
        } else {
            // send declare final to avoid timeout on blocked interest
            if let Some(face) = self.face.get().and_then(|f| f.upgrade()) {
                face.reject_interest(interest_id);
            }
            false
        }
    }

    fn send_declare(&self, ctx: RoutingContext<&mut Declare>) -> bool {
        self.schedule_declare(ctx)
    }

    fn queue_declare(&self, declare: RoutingContext<Declare>) -> Option<RoutingContext<Declare>> {
        self.declares.push(declare);
        None
    }

    fn send_queued_declares(&self) {
        self.declares
            .send_queued(|declare| self.schedule_declare(declare));
    }

    fn send_push(&self, msg: &mut Push, reliability: Reliability) -> bool {
        let msg = NetworkMessageMut {
            body: NetworkBodyMut::Push(msg),
            reliability,
        };
        self.schedule(msg)
    }

    fn send_request(&self, msg: &mut Request) -> bool {
        let qos = msg.ext_qos;
        let request_id = msg.id;
        let mut msg = NetworkMessageMut {
            body: NetworkBodyMut::Request(msg),
            reliability: Reliability::Reliable,
        };
        if self.can_schedule(&mut msg) {
            self.handler.schedule(msg).unwrap_or(false)
        } else {
            match self.face.get().and_then(|f| f.upgrade()) {
                Some(face) => face.send_response_final(&mut ResponseFinal {
                    rid: request_id,
                    ext_qos: qos,
                    ext_tstamp: None,
                }),
                None => tracing::error!("Uninitialized multiplexer!"),
            }
            false
        }
    }

    fn send_response(&self, msg: &mut Response) -> bool {
        let msg = NetworkMessageMut {
            body: NetworkBodyMut::Response(msg),
            reliability: Reliability::Reliable,
        };
        self.schedule(msg)
    }

    fn send_response_final(&self, msg: &mut ResponseFinal) -> bool {
        let msg = NetworkMessageMut {
            body: NetworkBodyMut::ResponseFinal(msg),
            reliability: Reliability::Reliable,
        };
        self.schedule(msg)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

pub struct McastMux {
    pub handler: TransportMulticast,
    pub(crate) face: OnceLock<Face>,
    pub(crate) interceptor: ArcSwapOption<InterceptorsChain>,
    declares: DeclareQueue,
}

impl McastMux {
    pub(crate) fn new(handler: TransportMulticast, interceptor: InterceptorsChain) -> McastMux {
        McastMux {
            handler,
            face: OnceLock::new(),
            interceptor: ArcSwapOption::new(interceptor.into()),
            declares: DeclareQueue::default(),
        }
    }

    fn schedule_declare(&self, ctx: RoutingContext<&mut Declare>) -> bool {
        let mut msg = NetworkMessageMut {
            body: NetworkBodyMut::Declare(ctx.msg),
            reliability: Reliability::Reliable,
        };
        let mut ctx = RoutingContext {
            msg: (),
            full_expr: ctx.full_expr,
        };

        self.interceptor.load().intercept(&mut msg, &mut ctx)
            && self.handler.schedule(msg).unwrap_or(false)
    }

    #[inline(always)]
    fn can_schedule(&self, msg: &mut NetworkMessageMut) -> bool {
        match self.interceptor.load().as_ref() {
            Some(interceptor) => interceptor.intercept(
                msg,
                &mut McastMuxContext {
                    mux: self,
                    cache: OnceCell::new(),
                    expr: OnceCell::new(),
                },
            ),
            None => true,
        }
    }

    #[inline(always)]
    fn schedule(&self, mut msg: NetworkMessageMut) -> bool {
        self.can_schedule(&mut msg) && self.handler.schedule(msg).unwrap_or(false)
    }
}

struct McastMuxContext<'a> {
    mux: &'a McastMux,
    cache: OnceCell<InterceptorCacheValueType>,
    expr: OnceCell<String>,
}

impl McastMuxContext<'_> {
    fn prefix(&self, msg: &NetworkMessageMut) -> Option<Arc<Resource>> {
        if let Some(wire_expr) = msg.wire_expr() {
            let wire_expr = wire_expr.to_owned();
            if let Some(face) = self.mux.face.get() {
                let rtables = zread!(face.tables.tables);

                if let Some(prefix) = rtables
                    .data
                    .get_sent_mapping(&face.state, &wire_expr.scope, wire_expr.mapping)
                    .cloned()
                {
                    return Some(prefix);
                }
            }
        }
        None
    }
}

impl InterceptorContext for McastMuxContext<'_> {
    fn face(&self) -> Option<Face> {
        self.mux.face.get().cloned()
    }

    fn full_expr(&self, msg: &NetworkMessageMut) -> Option<&str> {
        if self.expr.get().is_none() {
            if let Some(wire_expr) = msg.wire_expr() {
                if let Some(prefix) = self.prefix(msg) {
                    self.expr
                        .set(prefix.expr().to_string() + wire_expr.suffix.as_ref())
                        .ok();
                }
            }
        }
        self.expr.get().map(|x| x.as_str())
    }
    fn get_cache(&self, msg: &NetworkMessageMut) -> Option<&Box<dyn Any + Send + Sync>> {
        if self.cache.get().is_none() && msg.wire_expr().is_some_and(|we| !we.has_suffix()) {
            if let Some(prefix) = self.prefix(msg) {
                if let Some(face) = self.mux.face.get() {
                    // TODO interceptor can change between the initial load and the cache load
                    if let Some(cache) = self
                        .mux
                        .interceptor
                        .load()
                        .as_ref()
                        .and_then(|i| prefix.get_egress_cache(face, i))
                    {
                        self.cache.set(cache).ok();
                    }
                }
            }
        }
        self.cache.get().and_then(|c| c.get_ref().as_ref())
    }
}

impl EPrimitives for McastMux {
    fn send_interest(&self, ctx: RoutingContext<&mut Interest>) -> bool {
        let interest_id = ctx.msg.id;

        let mut msg = NetworkMessageMut {
            body: NetworkBodyMut::Interest(ctx.msg),
            reliability: Reliability::Reliable,
        };
        let mut ctx = RoutingContext {
            msg: (),
            full_expr: ctx.full_expr,
        };

        if self.interceptor.load().intercept(&mut msg, &mut ctx) {
            self.handler.schedule(msg).unwrap_or(false)
        } else {
            // send declare final to avoid timeout on blocked interest
            if let Some(face) = self.face.get() {
                face.reject_interest(interest_id);
            }
            false
        }
    }

    fn send_declare(&self, ctx: RoutingContext<&mut Declare>) -> bool {
        self.schedule_declare(ctx)
    }

    fn queue_declare(&self, declare: RoutingContext<Declare>) -> Option<RoutingContext<Declare>> {
        self.declares.push(declare);
        None
    }

    fn send_queued_declares(&self) {
        self.declares
            .send_queued(|declare| self.schedule_declare(declare));
    }

    fn send_push(&self, msg: &mut Push, reliability: Reliability) -> bool {
        let msg = NetworkMessageMut {
            body: NetworkBodyMut::Push(msg),
            reliability,
        };
        self.schedule(msg)
    }

    fn send_request(&self, msg: &mut Request) -> bool {
        let request_id = msg.id;
        let qos = msg.ext_qos;
        let mut msg = NetworkMessageMut {
            body: NetworkBodyMut::Request(msg),
            reliability: Reliability::Reliable,
        };
        if self.can_schedule(&mut msg) {
            self.handler.schedule(msg).unwrap_or(false)
        } else {
            match self.face.get() {
                Some(face) => face.send_response_final(&mut ResponseFinal {
                    rid: request_id,
                    ext_qos: qos,
                    ext_tstamp: None,
                }),
                None => tracing::error!("Uninitialized multiplexer!"),
            }
            false
        }
    }

    fn send_response(&self, msg: &mut Response) -> bool {
        let msg = NetworkMessageMut {
            body: NetworkBodyMut::Response(msg),
            reliability: Reliability::Reliable,
        };
        self.schedule(msg)
    }

    fn send_response_final(&self, msg: &mut ResponseFinal) -> bool {
        let msg = NetworkMessageMut {
            body: NetworkBodyMut::ResponseFinal(msg),
            reliability: Reliability::Reliable,
        };
        self.schedule(msg)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod declare_queue_tests {
    use std::sync::{Mutex, TryLockError};

    use honez_protocol::network::{
        declare::{self, DeclareBody, DeclareToken},
        Declare,
    };

    use super::*;

    pub(super) fn token_declaration(id: u32) -> RoutingContext<Declare> {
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

    pub(super) fn token_id(declare: &Declare) -> u32 {
        match &declare.body {
            DeclareBody::DeclareToken(token) => token.id,
            body => panic!("the test sends token declarations only, not {body:?}"),
        }
    }

    pub(super) fn is_locked<T>(lock: &Mutex<T>) -> bool {
        matches!(lock.try_lock(), Err(TryLockError::WouldBlock))
    }

    #[test]
    fn the_queue_sends_in_order_with_the_send_lock_and_without_the_queue_lock() {
        let queue = DeclareQueue::default();
        queue.push(token_declaration(1));
        queue.push(token_declaration(2));
        let mut sent = vec![];

        queue.send_queued(|declare| {
            let held = (is_locked(&queue.sending), is_locked(&queue.queued));
            sent.push((token_id(declare.msg), held));
            true
        });

        // The routing can add a declaration under `ctrl_lock` during a push.
        assert_eq!(sent, vec![(1, (true, false)), (2, (true, false))]);
        assert!(!is_locked(&queue.sending));
        assert!(zlock!(queue.queued).is_empty());
    }
}

#[cfg(all(test, feature = "test"))]
mod tests {
    use std::{
        any::Any,
        sync::{Arc, Mutex, OnceLock, Weak},
    };

    use honez_protocol::{
        core::{Reliability, WhatAmI, ZenohIdProto},
        network::{
            interest::Interest, Declare, NetworkBody, NetworkMessage, Push, Request, Response,
            ResponseFinal,
        },
    };
    use honez_transport::unicast::test_helpers::mock_transport_unicast;

    use super::{
        declare_queue_tests::{is_locked, token_declaration, token_id},
        *,
    };
    use crate::net::primitives::{send_declares_after, Declares, QueuedDeclares};

    fn sent_token_id(msg: &NetworkMessage) -> u32 {
        match &msg.body {
            NetworkBody::Declare(declare) => token_id(declare),
            body => panic!("the test sends declarations only, not {body:?}"),
        }
    }

    /// A [`Mux`] on a mock transport that gives each message it gets to `on_schedule`.
    fn mux_with(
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

    /// A [`Mux`] that records the token id of each declaration that goes out.
    fn recording_mux() -> (Arc<Mux>, Arc<Mutex<Vec<u32>>>, impl Sized) {
        let sent = Arc::new(Mutex::new(vec![]));
        let (mux, transport) = mux_with({
            let sent = sent.clone();
            move |_, msg| sent.lock().unwrap().push(sent_token_id(&msg))
        });
        (mux, sent, transport)
    }

    fn declarations_to(
        face: &Arc<impl EPrimitives + 'static>,
        ids: impl IntoIterator<Item = u32>,
    ) -> Declares {
        ids.into_iter()
            .map(|id| {
                let face: Arc<dyn EPrimitives + Send + Sync> = face.clone();
                (face, token_declaration(id))
            })
            .collect()
    }

    #[test]
    fn a_declaration_goes_out_before_a_declaration_computed_after_it_and_sent_first() {
        let ctrl_lock = Mutex::new(());
        let (mux, sent, _transport) = recording_mux();

        let first = QueuedDeclares::new(&ctrl_lock.lock().unwrap(), declarations_to(&mux, [1]));
        // Another thread computes a declaration for the same face after `ctrl_lock` is released,
        // and sends it before the first thread sends its declaration.
        send_declares_after(ctrl_lock.lock().unwrap(), declarations_to(&mux, [2]));
        first.send();

        assert_eq!(*sent.lock().unwrap(), vec![1, 2]);
    }

    #[test]
    fn the_queue_of_each_face_is_sent_one_time() {
        let ctrl_lock = Mutex::new(());
        let (mux, sent, _transport) = recording_mux();
        let (other_mux, other_sent, _other_transport) = recording_mux();
        let mut declares = declarations_to(&mux, [1, 2]);
        declares.extend(declarations_to(&other_mux, [3]));
        declares.extend(declarations_to(&mux, [4]));

        let queued = QueuedDeclares::new(&ctrl_lock.lock().unwrap(), declares);
        assert_eq!(queued.queues.len(), 2);
        queued.send();

        assert_eq!(*sent.lock().unwrap(), vec![1, 2, 4]);
        assert_eq!(*other_sent.lock().unwrap(), vec![3]);
    }

    #[test]
    fn a_declaration_sent_at_once_does_not_wait_for_the_queue() {
        let ctrl_lock = Mutex::new(());
        let sent = Arc::new(Mutex::new(vec![]));
        let (mux, _transport) = mux_with({
            let sent = sent.clone();
            move |mux, msg| {
                let entry = (sent_token_id(&msg), is_locked(&mux.declares.sending));
                sent.lock().unwrap().push(entry);
            }
        });

        let queued = QueuedDeclares::new(&ctrl_lock.lock().unwrap(), declarations_to(&mux, [1]));
        // The routing sends a declaration at once under its locks (a key expression of
        // `Resource::decl_key`): the push does not wait for a send of the queue.
        token_declaration(2).with_mut(|declare| mux.send_declare(declare));
        queued.send();

        assert_eq!(*sent.lock().unwrap(), vec![(2, false), (1, true)]);
    }

    #[test]
    fn queued_declarations_go_out_with_the_send_lock_and_without_ctrl_lock() {
        let ctrl_lock = Arc::new(Mutex::new(()));
        let sent = Arc::new(Mutex::new(vec![]));
        let (mux, _transport) = mux_with({
            let (ctrl_lock, sent) = (ctrl_lock.clone(), sent.clone());
            move |mux, msg| {
                let held = (is_locked(&mux.declares.sending), is_locked(&ctrl_lock));
                sent.lock().unwrap().push((sent_token_id(&msg), held));
            }
        });

        send_declares_after(ctrl_lock.lock().unwrap(), declarations_to(&mux, [1, 2]));

        assert_eq!(
            *sent.lock().unwrap(),
            vec![(1, (true, false)), (2, (true, false))]
        );
    }

    /// A face with no declaration queue, which records each declaration that it gets, and
    /// whether `ctrl_lock` is held at that time.
    struct FaceWithNoQueue {
        ctrl_lock: Arc<Mutex<()>>,
        sent: Mutex<Vec<(u32, bool)>>,
    }

    impl EPrimitives for FaceWithNoQueue {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn send_interest(&self, _ctx: RoutingContext<&mut Interest>) -> bool {
            unreachable!("the test sends declarations only")
        }

        fn send_declare(&self, ctx: RoutingContext<&mut Declare>) -> bool {
            let entry = (token_id(ctx.msg), is_locked(&self.ctrl_lock));
            self.sent.lock().unwrap().push(entry);
            true
        }

        fn send_push(&self, _msg: &mut Push, _reliability: Reliability) -> bool {
            unreachable!("the test sends declarations only")
        }

        fn send_request(&self, _msg: &mut Request) -> bool {
            unreachable!("the test sends declarations only")
        }

        fn send_response(&self, _msg: &mut Response) -> bool {
            unreachable!("the test sends declarations only")
        }

        fn send_response_final(&self, _msg: &mut ResponseFinal) -> bool {
            unreachable!("the test sends declarations only")
        }
    }

    #[test]
    fn declarations_to_a_face_with_no_queue_go_out_without_ctrl_lock() {
        let ctrl_lock = Arc::new(Mutex::new(()));
        let face = Arc::new(FaceWithNoQueue {
            ctrl_lock: ctrl_lock.clone(),
            sent: Mutex::new(vec![]),
        });

        send_declares_after(ctrl_lock.lock().unwrap(), declarations_to(&face, [1, 2]));

        assert_eq!(*face.sent.lock().unwrap(), vec![(1, false), (2, false)]);
    }
}
