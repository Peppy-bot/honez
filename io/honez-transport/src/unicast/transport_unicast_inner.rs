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

use std::{fmt::DebugStruct, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::sync::MutexGuard as AsyncMutexGuard;
use honez_link::Link;
use honez_protocol::{
    core::{Bound, RegionName, WhatAmI, ZenohIdProto},
    network::NetworkMessageMut,
    transport::TransportSn,
};
use honez_result::ZResult;
use honez_runtime::ZRuntime;

use super::link::{LinkUnicastWithOpenAck, MaybeOpenAck};
use crate::{
    unicast::{link::TransportLinkUnicast, TransportConfigUnicast},
    TransportPeerEventHandler,
};

pub(crate) type LinkError = (
    honez_result::Error,
    TransportLinkUnicast,
    Option<TransportLinkUnicast>,
    u8,
);
pub(crate) type TransportError = (honez_result::Error, Arc<dyn TransportUnicastTrait>, u8);
pub(crate) enum InitTransportError {
    Link(Box<LinkError>),
    Transport(TransportError),
}

pub(crate) type AddLinkResult<'a> = Result<
    (
        Box<dyn FnOnce() + Send + Sync + 'a>,
        Box<dyn FnOnce() + Send + Sync + 'a>,
        MaybeOpenAck,
        AsyncMutexGuard<'a, TransportStatus>,
    ),
    LinkError,
>;
pub(crate) type InitTransportResult = Result<Arc<dyn TransportUnicastTrait>, InitTransportError>;

pub(crate) enum TransportStatus {
    Uninitialized,
    Alive,
    /// No link joins the transport any more. The task that closes the transport keeps the lock
    /// of the status until the callback got `closed` and the transport left the manager.
    Closed,
}

/// Runs a close to its end, also when the caller drops this future: a transport that stays half
/// closed in the manager would refuse its peer for ever.
pub(crate) async fn run_close(
    close: impl Future<Output = ZResult<()>> + Send + 'static,
) -> ZResult<()> {
    ZRuntime::Net.spawn(close).await?
}

/// Calls `closed` of the callback. A panic of the callback does not stop the close.
pub(crate) async fn notify_closed(callback: Arc<dyn TransportPeerEventHandler>) {
    let _ = tokio::task::spawn_blocking(move || callback.closed()).await;
}

/*************************************/
/*      UNICAST TRANSPORT TRAIT      */
/*************************************/
#[async_trait]
pub(crate) trait TransportUnicastTrait: Send + Sync {
    /*************************************/
    /*            ACCESSORS              */
    /*************************************/
    fn set_callback(&self, callback: Arc<dyn TransportPeerEventHandler>);

    async fn get_status(&self) -> AsyncMutexGuard<'_, TransportStatus>;
    fn get_zid(&self) -> ZenohIdProto;
    fn get_whatami(&self) -> WhatAmI;
    fn get_callback(&self) -> Option<Arc<dyn TransportPeerEventHandler>>;
    fn get_links(&self) -> Vec<Link>;
    fn get_auth_ids(&self) -> super::authentication::TransportAuthId;
    #[cfg(feature = "shared-memory")]
    fn is_shm(&self) -> bool;
    fn is_qos(&self) -> bool;
    fn region_name(&self) -> Option<RegionName>;
    fn get_bound(&self) -> Option<Bound>;
    fn get_config(&self) -> &TransportConfigUnicast;
    #[cfg(feature = "stats")]
    fn stats(&self) -> honez_stats::TransportStats;

    /*************************************/
    /*               LINK                */
    /*************************************/
    /// Takes the lock of the status, so that the transport cannot close between a check of the
    /// status and this call.
    async fn add_link<'a>(
        &'a self,
        status_guard: AsyncMutexGuard<'a, TransportStatus>,
        link: LinkUnicastWithOpenAck,
        other_initial_sn: TransportSn,
        other_lease: Duration,
    ) -> AddLinkResult<'a>;

    /*************************************/
    /*                TX                 */
    /*************************************/
    /// Returns if the message has successfully been sent.
    fn schedule(&self, msg: NetworkMessageMut) -> ZResult<bool>;

    /*************************************/
    /*            TERMINATION            */
    /*************************************/
    async fn close(&self, reason: u8) -> ZResult<()>;

    /// Close a specific link within this transport.
    ///
    /// If the transport has multiple links (multilink), only the specified
    /// link is closed and the transport remains alive. If this is the last
    /// link, the entire transport is closed.
    async fn close_link(&self, link: Link) -> ZResult<()>;

    fn add_debug_fields<'a, 'b: 'a, 'c>(
        &self,
        s: &'c mut DebugStruct<'a, 'b>,
    ) -> &'c mut DebugStruct<'a, 'b> {
        s
    }
}
