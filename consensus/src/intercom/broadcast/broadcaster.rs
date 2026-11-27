use std::mem;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, oneshot, watch};
use tokio::time::{Interval, MissedTickBehavior};
use tycho_network::PeerId;
use tycho_util::{FastHashMap, FastHashSet};

use crate::dag::LastOwnPoint;
use crate::dyn_event;
use crate::effects::{AltFormat, BroadcastCtx, Cancelled, Ctx, RoundCtx, TaskResult};
use crate::intercom::broadcast::collector::CollectorStatus;
use crate::intercom::core::query::response::{BroadcastResponse, SignatureResponse};
use crate::intercom::core::query::{BroadcastQuery, QueryError, SignatureQuery};
use crate::intercom::peer_schedule::PeerState;
use crate::intercom::{Dispatcher, PeerSchedule};
use crate::models::{PeerCount, Point, Signature};

#[derive(Copy, Clone, Debug)]
pub enum BroadcasterSignal {
    Ok,
    Err,
}

pub struct Broadcaster {
    ctx: BroadcastCtx,
    /// Receiver may be closed (collector finished), so do not require `Ok` on send
    continue_interval: Interval,

    peer_updates: broadcast::Receiver<(PeerId, PeerState)>,
    removed_peers: FastHashSet<PeerId>,
    inflight_peers: FastHashSet<PeerId>,
    // every connected peer should receive broadcast, but only signer's signatures are accountable
    signers: Arc<FastHashSet<PeerId>>,
    signers_count: PeerCount,
    // results
    rejections: FastHashSet<PeerId>,
    signatures: FastHashMap<PeerId, Signature>,

    bcast_query: Arc<BroadcastQuery>,
    bcast_peers: FastHashSet<PeerId>,
    bcast_futures: FuturesUnordered<BoxFuture<'static, BcastFutureOutput>>,

    sig_query: Arc<SignatureQuery>,
    sig_peers: FastHashSet<PeerId>,
    sig_futures: FuturesUnordered<BoxFuture<'static, SigFutureOutput>>,

    point: Point,
}

struct BcastFutureOutput {
    peer_id: PeerId,
    result: Result<BroadcastResponse, QueryError>,
}

struct SigFutureOutput {
    peer_id: PeerId,
    after_bcast: bool,
    result: Result<SignatureResponse, QueryError>,
}

struct CollectorWire {
    /// Receiver may be closed (collector finished), so do not require `Ok` on send
    bcaster_signal: Option<oneshot::Sender<BroadcasterSignal>>,
    collector_status: watch::Receiver<CollectorStatus>,
}

fn account_broadcast_rejection(
    signers: &FastHashSet<PeerId>,
    rejections: &mut FastHashSet<PeerId>,
    peer_id: PeerId,
) {
    if signers.contains(&peer_id) {
        rejections.insert(peer_id);
    }
}

impl Broadcaster {
    pub fn new(
        dispatcher: Dispatcher,
        point: Point,
        peer_schedule: PeerSchedule,
        round_ctx: &RoundCtx,
    ) -> Self {
        let (signers, bcast_peers, peer_updates) = {
            let guard = peer_schedule.read();
            // `atomic` can be updated only under write lock, so view under read lock is consistent
            let signers = peer_schedule
                .atomic()
                .peers_for(point.info().round().next())
                .clone();
            let bcast_peers = guard.data.broadcast_receivers().clone();
            (signers, bcast_peers, guard.updates())
        };
        let signers_count =
            PeerCount::try_from(signers.len()).expect("validator set for current round is unknown");

        // cannot be copied from Collector, so just create a similar one and synchronise
        let mut continue_interval = tokio::time::interval(Duration::from_millis(
            round_ctx.conf().consensus.broadcast_retry_millis.get() as _,
        ));
        continue_interval.reset(); // no immediate tick
        continue_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        Self {
            ctx: BroadcastCtx::new(round_ctx, &point),
            continue_interval,

            peer_updates,
            signers,
            signers_count,
            removed_peers: FastHashSet::from_iter([*point.info().author()]), // no loopback
            inflight_peers: FastHashSet::default(),
            rejections: Default::default(),
            signatures: Default::default(),

            bcast_query: Arc::new(BroadcastQuery::new(dispatcher.clone(), &point)),
            bcast_peers,
            bcast_futures: FuturesUnordered::default(),

            sig_query: Arc::new(SignatureQuery::new(dispatcher, point.info().round())),
            sig_peers: FastHashSet::default(),
            sig_futures: FuturesUnordered::default(),

            point,
        }
    }

    /// returns evidence for broadcast point
    pub async fn run(
        &mut self,
        bcaster_signal: oneshot::Sender<BroadcasterSignal>,
        collector_status: watch::Receiver<CollectorStatus>,
    ) -> TaskResult<Arc<LastOwnPoint>> {
        // how this was supposed to work:
        // * in short: broadcast to all and gather signatures from those who accepted the point
        // * both broadcast and signature tasks have their own retry loop for every peer
        // * also, if a peer is not yet ready to accept, there is a loop between tasks of both sorts
        //   (we ping such a peer with a short signature request instead of sending the whole point)
        // * if any async task hangs for too long - try poll another sort of tasks
        // * if no task of some sort - try poll another sort of tasks
        // * periodically check if loop completion requirement is met (2F signs or 1F+1 fails) -
        //   is a tradeoff between gather at least 2F signatures and do not wait unresponsive peers
        //   (i.e. response bucketing where the last bucket is full and contains 2f-th element)
        // i.e. at any moment any peer may be in a single state:
        // * processing our broadcast request
        // * processing our signature request
        // * enqueued for any of two requests above
        // * rejected to sign our point (incl. rejection of the point itself and incorrect sig)
        // * successfully signed our point and dequeued
        tracing::debug!(
            parent: self.ctx.span(),
            current_peers = self.bcast_peers.len(),
            "start",
        );
        for peer in mem::take(&mut self.bcast_peers) {
            self.broadcast(&peer);
        }
        let mut wire = CollectorWire {
            bcaster_signal: Some(bcaster_signal),
            collector_status,
        };
        loop {
            tokio::select! {
                biased; // mandatory priority: signals lifecycle, updates, data lifecycle
                // rare event that may cause immediate completion
                result = wire.collector_status.changed() => {
                    if self.should_finish(&mut wire, result) {
                        break;
                    }
                },
                // rare event essential for up-to-date retries
                update = self.peer_updates.recv() => self.match_peer_updates(update)?,
                // either request signature immediately or postpone until retry
                Some(out) = self.bcast_futures.next() => {
                    self.match_broadcast_result(out);
                },
                // most frequent arm that provides data to decide if retry or fail or finish
                Some(out) = self.sig_futures.next() => {
                    self.match_signature_result(out);
                },
                else => {
                    let _guard = self.ctx.span().enter();
                    panic!("unhandled match arm in Broadcaster::run tokio::select");
                }
            }
        }
        Ok(Arc::new(LastOwnPoint {
            info: self.point.info().clone(),
            evidence: mem::take(&mut self.signatures),
            signers: self.signers_count,
        }))
    }

    pub fn update(&mut self, round_ctx: &RoundCtx) {
        self.ctx = BroadcastCtx::new(round_ctx, &self.point);
    }

    pub async fn run_continue(mut self) -> TaskResult<()> {
        let mut attempt: u8 = 1; // we do nothing at attempt==1 that Collector fires immediately
        // `self.bcast_peers` is not re-populated, so will add work only if none was added earlier
        for peer in mem::take(&mut self.bcast_peers) {
            self.broadcast(&peer);
        }
        loop {
            tokio::select! {
                biased; // mandatory priority: signals lifecycle, updates, data lifecycle
                // rare event essential for up-to-date retries
                update = self.peer_updates.recv() => self.match_peer_updates(update)?,
                _ = self.continue_interval.tick() => {
                    attempt = attempt.wrapping_add(1);
                    self.match_attempt(attempt);
                }
                // either request signature immediately or postpone until retry
                Some(out) = self.bcast_futures.next() => {
                    self.match_broadcast_result(out);
                },
                // most frequent arm that provides data to decide if retry or fail or finish
                Some(out) = self.sig_futures.next() => {
                    self.match_signature_result(out);
                },
                else => {
                    let _guard = self.ctx.span().enter();
                    panic!("unhandled match arm in Broadcaster::run_continue tokio::select");
                }
            }
        }
    }

    fn should_finish(
        &mut self,
        wire: &mut CollectorWire,
        collector_signal: Result<(), watch::error::RecvError>,
    ) -> bool {
        let collector_status = *wire.collector_status.borrow_and_update();

        let is_ready = if collector_signal.is_ok() {
            self.continue_interval.reset(); // synchronise tick delays

            if self.rejections.len() >= self.signers_count.reliable_minority() {
                if let Some(sender) = mem::take(&mut wire.bcaster_signal) {
                    _ = sender.send(BroadcasterSignal::Err);
                };
                true
            } else {
                if collector_status.attempt >= self.ctx.conf().consensus.min_sign_attempts.get()
                    && self.signatures.len() >= self.signers_count.majority_of_others()
                    && let Some(sender) = mem::take(&mut wire.bcaster_signal)
                {
                    _ = sender.send(BroadcasterSignal::Ok);
                };
                self.match_attempt(collector_status.attempt);
                false
            }
        } else {
            true
        };
        tracing::debug!(
            parent: self.ctx.span(),
            result = is_ready,
            collector = format!(
                "{{ {collector_signal:?}, attempt={}, ready={} }}",
                collector_status.attempt,
                collector_status.ready
            ),
            signatures = self.signatures.len(),
            "2F" = self.signers_count.majority_of_others(),
            rejections = self.rejections.len(),
            "F+1" = self.signers_count.reliable_minority(),
            "ready?",
        );
        is_ready
    }

    fn match_attempt(&mut self, attempt: u8) {
        // `Collector` emits `1` immediately, that's when we start broadcasts, so ignored here;
        // don't bother to do nothing at 257th attempt
        if attempt == 0 {
            // network is stuck, give all broadcast filters a push; forget rejections
            self.sig_peers.clear();
            self.rejections.clear();
            self.sig_futures.clear();
            self.bcast_futures.clear();
            self.inflight_peers.clear();
            let peers = self.signers.clone();
            BroadcastCtx::retry(peers.len());
            for peer in &*peers {
                self.broadcast(peer);
            }
        } else if attempt > 1 {
            let peers = mem::take(&mut self.sig_peers);
            BroadcastCtx::retry(peers.len());
            for peer in &peers {
                self.request_signature(false, peer);
            }
        }
    }

    fn match_broadcast_result(&mut self, out: BcastFutureOutput) {
        assert!(
            self.inflight_peers.remove(&out.peer_id),
            "peer broadcast query not in flight"
        );
        match out.result {
            Err(QueryError::TlError(error)) => {
                account_broadcast_rejection(
                    self.signers.as_ref(),
                    &mut self.rejections,
                    out.peer_id,
                );
                tracing::warn!(
                    parent: self.ctx.span(),
                    peer = display(out.peer_id.alt()),
                    error = display(&error),
                    "bad response to broadcast from"
                );
                self.bcast_query.report(&out.peer_id, error);
            }
            Err(QueryError::Network(error)) => {
                self.sig_peers.insert(out.peer_id); // lighter weight retry loop
                tracing::debug!(
                    parent: self.ctx.span(),
                    peer = display(out.peer_id.alt()),
                    error = display(error),
                    "failed to send broadcast to"
                );
            }
            Ok(BroadcastResponse) => {
                // self.sig_peers.insert(*peer_id); // give some time to validate
                self.request_signature(true, &out.peer_id); // fast nodes may have delivered it as a dependency
                tracing::trace!(
                    parent: self.ctx.span(),
                    peer = display(out.peer_id.alt()),
                    "finished broadcast to"
                );
            }
        }
    }

    fn match_signature_result(&mut self, out: SigFutureOutput) {
        assert!(
            self.inflight_peers.remove(&out.peer_id),
            "peer signature query not in flight"
        );
        match out.result {
            Err(QueryError::TlError(error)) => {
                self.rejections.insert(out.peer_id);
                tracing::warn!(
                    parent: self.ctx.span(),
                    peer = display(out.peer_id.alt()),
                    error = display(&error),
                    "bad signature response from"
                );
                self.sig_query.report(&out.peer_id, error);
            }
            Err(QueryError::Network(error)) => {
                self.sig_peers.insert(out.peer_id); // let it retry
                tracing::debug!(
                    parent: self.ctx.span(),
                    peer = display(out.peer_id.alt()),
                    error = display(error),
                    "failed to query signature from"
                );
            }
            Ok(response) => {
                let level = match response {
                    SignatureResponse::Rejected(_) => tracing::Level::WARN,
                    _ => tracing::Level::DEBUG,
                };
                dyn_event!(
                    parent: self.ctx.span(),
                    level,
                    peer = display(out.peer_id.alt()),
                    response = display(response.alt()),
                    "signature response from"
                );
                match response {
                    SignatureResponse::Signature(signature) => {
                        if self.signers.contains(&out.peer_id) {
                            if signature.verify(&out.peer_id, self.point.info().id()) {
                                self.signatures.insert(out.peer_id, signature);
                                BroadcastCtx::sig_collected();
                            } else {
                                // any invalid signature lowers our chances
                                // to successfully finish current round
                                self.rejections.insert(out.peer_id);
                                BroadcastCtx::sig_rejected();
                                BroadcastCtx::sig_unreliable();
                            }
                        } else {
                            BroadcastCtx::sig_unreliable();
                        }
                    }
                    SignatureResponse::NoPoint => {
                        if out.after_bcast {
                            _ = self.sig_peers.insert(out.peer_id); // retry on next attempt
                        } else {
                            self.broadcast(&out.peer_id); // send data immediately
                        }
                    }
                    SignatureResponse::TryLater => _ = self.sig_peers.insert(out.peer_id),
                    SignatureResponse::Rejected(_) => {
                        if self.signers.contains(&out.peer_id) {
                            self.rejections.insert(out.peer_id);
                            BroadcastCtx::sig_rejected();
                        } else {
                            BroadcastCtx::sig_unreliable();
                        }
                    }
                }
            }
        }
    }

    fn broadcast(&mut self, peer_id: &PeerId) {
        if !self.removed_peers.contains(peer_id) {
            assert!(
                self.inflight_peers.insert(*peer_id),
                "cannot broadcast: peer already in flight"
            );
            self.bcast_futures.push({
                let bcast_query = self.bcast_query.clone();
                let peer_id = *peer_id;
                Box::pin(async move {
                    let result = bcast_query.send(&peer_id).await;
                    BcastFutureOutput { peer_id, result }
                })
            });
            tracing::trace!(
                parent: self.ctx.span(),
                peer = display(peer_id.alt()),
                "sending broadcast to"
            );
        } else {
            tracing::warn!(
                parent: self.ctx.span(),
                peer = display(peer_id.alt()),
                "will not broadcast to"
            );
        }
    }

    fn request_signature(&mut self, after_bcast: bool, peer_id: &PeerId) {
        if !self.removed_peers.contains(peer_id) && self.signers.contains(peer_id) {
            assert!(
                self.inflight_peers.insert(*peer_id),
                "cannot request signature: peer already in flight"
            );
            self.sig_futures.push({
                let sig_query = self.sig_query.clone();
                let peer_id = *peer_id;
                Box::pin(async move {
                    let result = sig_query.send(&peer_id).await;
                    SigFutureOutput {
                        peer_id,
                        after_bcast,
                        result,
                    }
                })
            });
            tracing::trace!(
                parent: self.ctx.span(),
                peer = display(peer_id.alt()),
                "requesting signature from"
            );
        } else {
            tracing::warn!(
                parent: self.ctx.span(),
                peer = display(peer_id.alt()),
                "will not request signature from"
            );
        }
    }

    fn match_peer_updates(
        &mut self,
        result: Result<(PeerId, PeerState), RecvError>,
    ) -> TaskResult<()> {
        match result {
            Ok((peer_id, new_state)) => {
                tracing::info!(
                    parent: self.ctx.span(),
                    peer = display(peer_id.alt()),
                    new_state = debug(new_state),
                    "peer state update",
                );
                match new_state {
                    PeerState::Resolved => {
                        self.removed_peers.remove(&peer_id);
                        self.rejections.remove(&peer_id);
                        if !self.inflight_peers.contains(&peer_id) {
                            self.bcast_peers.remove(&peer_id);
                            self.sig_peers.remove(&peer_id);
                            // let peer determine current consensus round
                            self.broadcast(&peer_id);
                        }
                    }
                    PeerState::Unknown => _ = self.removed_peers.insert(peer_id),
                }
                Ok(())
            }
            Err(err @ RecvError::Lagged(_)) => {
                tracing::error!(
                    parent: self.ctx.span(),
                    error = display(err),
                    "peer state update"
                );
                Ok(())
            }
            Err(err @ RecvError::Closed) => {
                tracing::error!(
                    parent: self.ctx.span(),
                    error = display(err),
                    "peer state update"
                );
                Err(Cancelled())
            }
        }
    }
}

impl BroadcastCtx {
    fn retry(amount: usize) {
        metrics::counter!("tycho_mempool_broadcaster_retry_count").increment(amount as u64);
    }
    fn sig_collected() {
        metrics::counter!("tycho_mempool_signatures_collected_count").increment(1);
    }
    fn sig_rejected() {
        metrics::counter!("tycho_mempool_signatures_rejected_count").increment(1);
    }
    fn sig_unreliable() {
        metrics::counter!("tycho_mempool_signatures_unreliable_count").increment(1);
    }
}

#[cfg(test)]
mod tests {
    use tycho_network::PeerId;
    use tycho_util::FastHashSet;

    use super::account_broadcast_rejection;

    #[test]
    fn broadcast_tl_error_counts_only_current_signers() {
        let current_signer = PeerId([1; 32]);
        let future_only_peer = PeerId([2; 32]);
        let signers = FastHashSet::from_iter([current_signer]);
        let mut rejections = FastHashSet::default();

        account_broadcast_rejection(&signers, &mut rejections, current_signer);
        assert!(rejections.contains(&current_signer));

        account_broadcast_rejection(&signers, &mut rejections, future_only_peer);
        assert!(!rejections.contains(&future_only_peer));
        assert_eq!(rejections.len(), 1);
    }
}

#[cfg(test)]
mod loopback_tests {
    use std::future::{Ready, ready};
    use std::mem;
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::StreamExt;
    use tokio::sync::{oneshot, watch};
    use tokio::time::timeout;
    use tycho_crypto::ed25519::{KeyPair, SecretKey};
    use tycho_network::{
        Address, DhtService, KnownPeerHandle, Network, OverlayId, OverlayService, PeerId,
        PrivateOverlay, Response, Router, Service, ServiceRequest,
    };
    use tycho_util::FastHashSet;

    use super::{Broadcaster, BroadcasterSignal, CollectorWire};
    use crate::effects::{EngineCtx, MempoolRayon, RoundCtx, TaskTracker};
    use crate::intercom::broadcast::collector::CollectorStatus;
    use crate::intercom::core::query::QueryError;
    use crate::intercom::core::query::request::QueryRequestRaw;
    use crate::intercom::core::query::response::{BroadcastResponse, SignatureResponse};
    use crate::intercom::{Dispatcher, InitPeers, PeerSchedule, QueryRequestTag, Responder};
    use crate::models::{PointId, Signature};
    use crate::moderator::Moderator;
    use crate::test_utils::default_test_config;

    const CURRENT_HONEST_1: usize = 0;
    const CURRENT_HONEST_2: usize = 1;
    const CURRENT_MALFORMED: usize = 2;
    const FUTURE_MALFORMED: usize = 3;
    const FUTURE_VALID_START: usize = 4;
    const REMOTE_COUNT: usize = 7;

    #[derive(Default)]
    struct ServiceCounts {
        broadcasts: AtomicUsize,
        signatures: AtomicUsize,
    }

    struct ScriptedService {
        counts: Arc<ServiceCounts>,
        malformed_broadcast: bool,
        signature: Option<Signature>,
    }

    impl Service<ServiceRequest> for ScriptedService {
        type QueryResponse = Response;
        type OnQueryFuture = Ready<Option<Response>>;
        type OnMessageFuture = Ready<()>;

        fn on_query(&self, req: ServiceRequest) -> Self::OnQueryFuture {
            let raw = QueryRequestRaw::new(req.body).expect("valid broadcaster query");
            let response = match raw.tag {
                QueryRequestTag::Broadcast => {
                    self.counts.broadcasts.fetch_add(1, Ordering::Relaxed);
                    if self.malformed_broadcast {
                        Response {
                            version: Default::default(),
                            body: Bytes::new(),
                        }
                    } else {
                        Response::from_tl(BroadcastResponse)
                    }
                }
                QueryRequestTag::Signature => {
                    self.counts.signatures.fetch_add(1, Ordering::Relaxed);
                    let response = self
                        .signature
                        .clone()
                        .map_or(SignatureResponse::NoPoint, SignatureResponse::Signature);
                    Response::from_tl(response)
                }
                QueryRequestTag::Download => panic!("unexpected download query"),
            };
            ready(Some(response))
        }

        fn on_message(&self, _req: ServiceRequest) -> Self::OnMessageFuture {
            ready(())
        }
    }

    struct RemoteEndpoint {
        network: Network,
        peer_id: PeerId,
        counts: Arc<ServiceCounts>,
    }

    fn make_sender(secret: &SecretKey, overlay_id: OverlayId) -> (Network, PrivateOverlay) {
        let keys = KeyPair::from(secret);
        let local_id = PeerId::from(keys.public_key);
        let (dht_tasks, dht_service) = DhtService::builder(local_id).build();
        let (overlay_tasks, overlay_service) = OverlayService::builder(local_id)
            .with_dht_service(dht_service.clone())
            .build();
        let router = Router::builder()
            .route(dht_service.clone())
            .route(overlay_service.clone())
            .build();
        let network = Network::builder()
            .with_private_key(secret.to_bytes())
            .build((Ipv4Addr::LOCALHOST, 0), router)
            .expect("bind sender loopback endpoint");

        dht_tasks.spawn_without_bootstrap(&network);
        overlay_tasks.spawn(&network);

        let peer_resolver = dht_service.make_peer_resolver().build(&network);
        let private_overlay = PrivateOverlay::builder(overlay_id)
            .with_peer_resolver(peer_resolver)
            .build(Responder::default());
        assert!(overlay_service.add_private_overlay(&private_overlay));

        (network, private_overlay)
    }

    fn make_remote(
        secret_byte: u8,
        overlay_id: OverlayId,
        sender_id: PeerId,
        point_id: &PointId,
        malformed_broadcast: bool,
        signs: bool,
    ) -> RemoteEndpoint {
        let secret = SecretKey::from_bytes([secret_byte; 32]);
        let keys = KeyPair::from(&secret);
        let peer_id = PeerId::from(keys.public_key);
        let counts = Arc::new(ServiceCounts::default());
        let service = ScriptedService {
            counts: counts.clone(),
            malformed_broadcast,
            signature: signs.then(|| Signature::sign(&keys, point_id)),
        };

        let (overlay_tasks, overlay_service) = OverlayService::builder(peer_id).build();
        let private_overlay = PrivateOverlay::builder(overlay_id)
            .with_entries([sender_id])
            .build(service);
        assert!(overlay_service.add_private_overlay(&private_overlay));

        let router = Router::builder().route(overlay_service).build();
        let network = Network::builder()
            .with_private_key(secret.to_bytes())
            .build((Ipv4Addr::LOCALHOST, 0), router)
            .expect("bind remote loopback endpoint");
        overlay_tasks.spawn(&network);

        RemoteEndpoint {
            network,
            peer_id,
            counts,
        }
    }

    fn indexed_subset(peers: &[PeerId]) -> Vec<(PeerId, u16)> {
        peers
            .iter()
            .enumerate()
            .map(|(index, peer_id)| (*peer_id, index as u16))
            .collect()
    }

    fn is_advertised_loopback(network: &Network) -> bool {
        matches!(network.remote_addr(), Address::Ip { ip, .. } if ip.is_loopback())
    }

    #[derive(Debug, PartialEq, Eq)]
    enum ObservedSignal {
        Ok,
        Err,
        Missing,
    }

    #[derive(Debug)]
    struct Observation {
        current_malformed_tl_error: bool,
        future_malformed_tl_error: bool,
        valid_future_acks: usize,
        honest_current_acks: usize,
        broadcast_network_errors: usize,
        valid_signatures: usize,
        signature_errors: usize,
        broadcast_counts: [usize; REMOTE_COUNT],
        signature_counts: [usize; REMOTE_COUNT],
        reliable_minority: usize,
        majority_of_others: usize,
        rejections: usize,
        signatures: usize,
        future_counted: bool,
        signal: ObservedSignal,
        should_finish: bool,
    }

    // Staged scope: real loopback queries and broadcaster thresholds; no Collector or RoundTask.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn scheduled_future_malformed_broadcast_does_not_trip_current_f_plus_one() {
        let merged_conf = default_test_config();
        let point = merged_conf.genesis();
        let local_secret = SecretKey::from_bytes(merged_conf.overlay_id.0);
        let local_keys = Arc::new(KeyPair::from(&local_secret));
        let local_id = PeerId::from(local_keys.public_key);
        assert_eq!(local_id, *point.info().author());

        let (sender_network, private_overlay) = make_sender(&local_secret, merged_conf.overlay_id);
        let remotes = vec![
            make_remote(
                1,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                false,
                true,
            ),
            make_remote(
                2,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                false,
                true,
            ),
            make_remote(
                3,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                true,
                false,
            ),
            make_remote(
                4,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                true,
                false,
            ),
            make_remote(
                5,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                false,
                false,
            ),
            make_remote(
                6,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                false,
                false,
            ),
            make_remote(
                7,
                merged_conf.overlay_id,
                local_id,
                point.info().id(),
                false,
                false,
            ),
        ];

        assert!(sender_network.local_addr().ip().is_loopback());
        assert!(is_advertised_loopback(&sender_network));
        for remote in &remotes {
            assert!(remote.network.local_addr().ip().is_loopback());
            assert!(is_advertised_loopback(&remote.network));
        }

        let known_peer_handles = remotes
            .iter()
            .map(|remote| {
                let peer_info = Arc::new(remote.network.sign_peer_info(0, u32::MAX));
                sender_network
                    .known_peers()
                    .insert(peer_info, false)
                    .expect("insert loopback peer info")
            })
            .collect::<Vec<KnownPeerHandle>>();

        let current = vec![
            local_id,
            remotes[CURRENT_HONEST_1].peer_id,
            remotes[CURRENT_HONEST_2].peer_id,
            remotes[CURRENT_MALFORMED].peer_id,
        ];
        let future = remotes[FUTURE_MALFORMED..]
            .iter()
            .map(|remote| remote.peer_id)
            .collect::<Vec<_>>();

        let peer_schedule = PeerSchedule::new(local_keys, private_overlay.clone());
        peer_schedule.init(&merged_conf, &InitPeers::new(current.clone()));
        let current_start = merged_conf.conf.genesis_round.next();
        peer_schedule.apply_scheduled(current_start);
        let future_start = current_start.next();
        peer_schedule.set_peers(&InitPeers {
            prev_start_round: 0,
            prev_v_set: Vec::new(),
            prev_v_subset: Vec::new(),
            curr_start_round: future_start.0,
            curr_v_set: future.clone(),
            curr_v_subset: indexed_subset(&future),
            next_v_set: Vec::new(),
        });

        let dispatcher = Dispatcher::new(
            &sender_network,
            &private_overlay,
            &Moderator::new_stub(),
            &merged_conf.conf,
        );
        let task_tracker = TaskTracker::default();
        let rayon = MempoolRayon::new(merged_conf.node_config().rayon_threads)
            .expect("create test rayon pool");
        let engine_ctx = EngineCtx::new(
            merged_conf.conf.genesis_round,
            &merged_conf.conf,
            &task_tracker,
            &rayon,
        );
        let round_ctx = RoundCtx::new(&engine_ctx, merged_conf.conf.genesis_round);
        let mut broadcaster =
            Broadcaster::new(dispatcher, point, peer_schedule.clone(), &round_ctx);

        assert_eq!(broadcaster.signers.len(), current.len());
        for peer_id in &current {
            assert!(broadcaster.signers.contains(peer_id));
        }
        for peer_id in &future {
            assert!(!broadcaster.signers.contains(peer_id));
        }
        assert_eq!(broadcaster.bcast_peers.len(), REMOTE_COUNT);
        for remote in &remotes {
            assert!(broadcaster.bcast_peers.contains(&remote.peer_id));
        }

        let scenario = timeout(Duration::from_secs(10), async {
            for peer_id in mem::take(&mut broadcaster.bcast_peers) {
                broadcaster.broadcast(&peer_id);
            }

            let mut tl_errors = FastHashSet::default();
            let mut acknowledgements = FastHashSet::default();
            let mut broadcast_network_errors = FastHashSet::default();
            while let Some(out) = broadcaster.bcast_futures.next().await {
                match &out.result {
                    Err(QueryError::TlError(_)) => _ = tl_errors.insert(out.peer_id),
                    Err(QueryError::Network(_)) => {
                        _ = broadcast_network_errors.insert(out.peer_id);
                    }
                    Ok(BroadcastResponse) => _ = acknowledgements.insert(out.peer_id),
                }
                broadcaster.match_broadcast_result(out);
            }

            let mut valid_signatures = FastHashSet::default();
            let mut signature_errors = FastHashSet::default();
            while let Some(out) = broadcaster.sig_futures.next().await {
                match &out.result {
                    Ok(SignatureResponse::Signature(_)) => {
                        _ = valid_signatures.insert(out.peer_id);
                    }
                    Ok(_) | Err(_) => _ = signature_errors.insert(out.peer_id),
                }
                broadcaster.match_signature_result(out);
            }

            let status = CollectorStatus {
                attempt: merged_conf.conf.consensus.min_sign_attempts.get(),
                ready: false,
            };
            let (_status_tx, status_rx) = watch::channel(status);
            let (signal_tx, signal_rx) = oneshot::channel();
            let mut wire = CollectorWire {
                bcaster_signal: Some(signal_tx),
                collector_status: status_rx,
            };
            let should_finish = broadcaster.should_finish(&mut wire, Ok(()));
            let signal = match timeout(Duration::from_secs(1), signal_rx).await {
                Ok(Ok(BroadcasterSignal::Ok)) => ObservedSignal::Ok,
                Ok(Ok(BroadcasterSignal::Err)) => ObservedSignal::Err,
                Ok(Err(_)) | Err(_) => ObservedSignal::Missing,
            };

            Observation {
                current_malformed_tl_error: tl_errors.contains(&remotes[CURRENT_MALFORMED].peer_id),
                future_malformed_tl_error: tl_errors.contains(&remotes[FUTURE_MALFORMED].peer_id),
                valid_future_acks: remotes[FUTURE_VALID_START..]
                    .iter()
                    .filter(|remote| acknowledgements.contains(&remote.peer_id))
                    .count(),
                honest_current_acks: remotes[..CURRENT_MALFORMED]
                    .iter()
                    .filter(|remote| acknowledgements.contains(&remote.peer_id))
                    .count(),
                broadcast_network_errors: broadcast_network_errors.len(),
                valid_signatures: valid_signatures.len(),
                signature_errors: signature_errors.len(),
                broadcast_counts: std::array::from_fn(|index| {
                    remotes[index].counts.broadcasts.load(Ordering::Relaxed)
                }),
                signature_counts: std::array::from_fn(|index| {
                    remotes[index].counts.signatures.load(Ordering::Relaxed)
                }),
                reliable_minority: broadcaster.signers_count.reliable_minority(),
                majority_of_others: broadcaster.signers_count.majority_of_others(),
                rejections: broadcaster.rejections.len(),
                signatures: broadcaster.signatures.len(),
                future_counted: broadcaster
                    .rejections
                    .contains(&remotes[FUTURE_MALFORMED].peer_id),
                signal,
                should_finish,
            }
        })
        .await;

        drop(broadcaster);
        drop(peer_schedule);
        let shutdown = timeout(Duration::from_secs(5), async {
            sender_network.shutdown().await;
            for remote in &remotes {
                remote.network.shutdown().await;
            }
        })
        .await;
        assert!(shutdown.is_ok(), "loopback network shutdown timed out");
        assert!(sender_network.is_closed());
        assert!(remotes.iter().all(|remote| remote.network.is_closed()));
        timeout(Duration::from_secs(1), task_tracker.stop())
            .await
            .expect("task tracker shutdown timed out");
        drop(known_peer_handles);

        let observation = scenario.expect("loopback broadcaster scenario timed out");
        println!("staged loopback observation: {observation:?}");

        assert!(observation.current_malformed_tl_error);
        assert!(observation.future_malformed_tl_error);
        assert_eq!(observation.valid_future_acks, 3);
        assert_eq!(observation.honest_current_acks, 2);
        assert_eq!(observation.broadcast_network_errors, 0);
        assert_eq!(observation.valid_signatures, 2);
        assert_eq!(observation.signature_errors, 0);
        assert_eq!(observation.broadcast_counts, [1; REMOTE_COUNT]);
        assert_eq!(observation.signature_counts, [1, 1, 0, 0, 0, 0, 0]);
        assert_eq!(observation.reliable_minority, 2);
        assert_eq!(observation.majority_of_others, 2);
        assert_eq!(observation.rejections, 1);
        assert_eq!(observation.signatures, 2);
        assert!(!observation.future_counted);
        assert_eq!(observation.signal, ObservedSignal::Ok);
        assert!(!observation.should_finish);
    }
}
