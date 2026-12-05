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
mod demux;
mod mux;

use std::{
    any::Any,
    sync::{Arc, MutexGuard},
};

pub use demux::*;
pub use mux::*;
use honez_protocol::{
    core::Reliability,
    network::{interest::Interest, Declare, Push, Request, Response, ResponseFinal},
};

use super::routing::RoutingContext;

pub trait Primitives: Send + Sync {
    fn send_interest(&self, msg: &mut Interest);

    fn send_declare(&self, msg: &mut Declare);

    fn send_push_consume(&self, msg: &mut Push, reliability: Reliability, consume: bool);

    #[inline(always)]
    fn send_push(&self, msg: &mut Push, reliability: Reliability) {
        self.send_push_consume(msg, reliability, true)
    }

    fn send_request(&self, msg: &mut Request);

    fn send_response(&self, msg: &mut Response);

    fn send_response_final(&self, msg: &mut ResponseFinal);

    fn send_close(&self);

    #[allow(dead_code)]
    fn as_any(&self) -> &dyn Any;
}

pub(crate) trait EPrimitives: Send + Sync {
    fn as_any(&self) -> &dyn Any;

    fn send_interest(&self, ctx: RoutingContext<&mut Interest>) -> bool;

    fn send_declare(&self, ctx: RoutingContext<&mut Declare>) -> bool;

    /// Adds `declare` to the declaration queue of the face, to go out at the next
    /// [`EPrimitives::send_queued_declares`] or [`EPrimitives::send_declare`]. A face with no
    /// declaration queue gives `declare` back.
    fn queue_declare(&self, declare: RoutingContext<Declare>) -> Option<RoutingContext<Declare>> {
        Some(declare)
    }

    /// Sends the declarations of the queue of the face, in their order.
    fn send_queued_declares(&self) {}

    fn send_push(&self, msg: &mut Push, reliability: Reliability) -> bool;

    fn send_request(&self, msg: &mut Request) -> bool;

    fn send_response(&self, msg: &mut Response) -> bool;

    fn send_response_final(&self, msg: &mut ResponseFinal) -> bool;
}

/// The declarations that the routing computes under `ctrl_lock`, each one with its face.
pub(crate) type Declares = Vec<(Arc<dyn EPrimitives + Send + Sync>, RoutingContext<Declare>)>;

/// Declarations in the queues of their faces, which go out after `ctrl_lock` is released.
///
/// Two threads can compute declarations for the same face one after the other under
/// `ctrl_lock`, and send them after they release it. The queue of the face keeps the order of
/// the computation, so the remote node does not get an undeclaration before its declaration.
#[must_use = "the queued declarations go out only at `send`"]
pub(crate) struct QueuedDeclares {
    queues: Vec<Arc<dyn EPrimitives + Send + Sync>>,
    unqueued: Declares,
}

impl QueuedDeclares {
    /// Adds `declares` to the queues of their faces while `_ctrl_lock` is held.
    pub(crate) fn new(_ctrl_lock: &MutexGuard<'_, ()>, declares: Declares) -> Self {
        let mut queued = QueuedDeclares {
            queues: vec![],
            unqueued: vec![],
        };
        for (face, declare) in declares {
            match face.queue_declare(declare) {
                Some(declare) => queued.unqueued.push((face, declare)),
                None if !queued.queues.iter().any(|queue| is_same_face(queue, &face)) => {
                    queued.queues.push(face)
                }
                None => {}
            }
        }
        queued
    }

    /// Sends the declarations. A push to a transport can wait for a free batch, so call it after
    /// `ctrl_lock` is released.
    pub(crate) fn send(self) {
        for face in self.queues {
            face.send_queued_declares();
        }
        for (face, declare) in self.unqueued {
            declare.with_mut(|declare| face.send_declare(declare));
        }
    }
}

/// Adds `declares` to the queues of their faces under `ctrl_lock`, releases it, and sends them.
pub(crate) fn send_declares_after(ctrl_lock: MutexGuard<'_, ()>, declares: Declares) {
    let queued = QueuedDeclares::new(&ctrl_lock, declares);
    drop(ctrl_lock);
    queued.send();
}

fn is_same_face(
    face: &Arc<dyn EPrimitives + Send + Sync>,
    other: &Arc<dyn EPrimitives + Send + Sync>,
) -> bool {
    Arc::as_ptr(face).cast::<()>() == Arc::as_ptr(other).cast::<()>()
}

#[derive(Default)]
pub struct DummyPrimitives;

impl Primitives for DummyPrimitives {
    fn send_interest(&self, _msg: &mut Interest) {}

    fn send_declare(&self, _msg: &mut Declare) {}

    fn send_push_consume(&self, _msg: &mut Push, _reliability: Reliability, _consume: bool) {}

    fn send_request(&self, _msg: &mut Request) {}

    fn send_response(&self, _msg: &mut Response) {}

    fn send_response_final(&self, _msg: &mut ResponseFinal) {}

    fn send_close(&self) {}

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl EPrimitives for DummyPrimitives {
    fn send_interest(&self, _ctx: RoutingContext<&mut Interest>) -> bool {
        false
    }

    fn send_declare(&self, _ctx: RoutingContext<&mut Declare>) -> bool {
        false
    }

    fn send_push(&self, _msg: &mut Push, _reliability: Reliability) -> bool {
        false
    }

    fn send_request(&self, _msg: &mut Request) -> bool {
        false
    }

    fn send_response(&self, _msg: &mut Response) -> bool {
        false
    }

    fn send_response_final(&self, _msg: &mut ResponseFinal) -> bool {
        false
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
