use std::iter;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::HashSetExt;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, oneshot};
use tokio::time::{Interval, MissedTickBehavior};
use tracing::Instrument;
use tycho_network::PeerId;
use tycho_util::mem::Reclaimer;
use tycho_util::metrics::HistogramGuard;
use tycho_util::{FastDashMap, FastHashSet};

use crate::dag::{BasicVerifier, IllFormedReason, VerifyError};
use crate::effects::{AltFormat, Cancelled, Ctx, DownloadCtx, MempoolRayon, TaskResult};
use crate::engine::{MempoolConfig, NodeConfig};
use crate::intercom::core::query::response::DownloadResponse;
use crate::intercom::core::query::{DownloadQuery, QueryError};
use crate::intercom::dependency::limiter::Limiter;
use crate::intercom::dependency::peer_queue::PeerQueue;
use crate::intercom::peer_schedule::PeerState;
use crate::intercom::{Dispatcher, PeerSchedule, QueryRequestTag};
use crate::models::{
    EvidenceSigError, ParseResult, PeerCount, Point, PointId, PointIntegrityError,
};
use crate::moderator::JournalNetworkEvent;

#[derive(Clone)]
pub struct Downloader {
    inner: Arc<DownloaderInner>,
}

pub enum DownloadResult {
    NotFound,
    Verified(Point),
    IllFormed(Point, VerifyError),
}

struct DownloaderInner {
    dispatcher: Dispatcher,
    peer_schedule: PeerSchedule,
    limiter: Limiter,
    by_depender: FastDashMap<PeerId, Arc<Semaphore>>,
    unresolved_reported_at: FastDashMap<PeerId, Instant>,
    max_per_depender: usize,
    #[cfg(test)]
    query_stub: Option<StubQuery>,
}

#[cfg(test)]
type StubQuery = Arc<
    dyn Fn(PointId, PeerId) -> BoxFuture<'static, Result<DownloadResponse<Bytes>, QueryError>>
        + Send
        + Sync,
>;

#[cfg(test)]
const DOWNLOAD_SLICE: Duration = Duration::from_millis(40);
#[cfg(not(test))]
const DOWNLOAD_SLICE: Duration = Duration::from_secs(5);

#[cfg(test)]
const DOWNLOAD_COOLDOWN: Duration = Duration::from_millis(10);
#[cfg(not(test))]
const DOWNLOAD_COOLDOWN: Duration = Duration::from_millis(250);

impl Downloader {
    pub fn new(dispatcher: &Dispatcher, peer_schedule: &PeerSchedule) -> Self {
        Self {
            inner: Arc::new(DownloaderInner {
                dispatcher: dispatcher.clone(),
                peer_schedule: peer_schedule.clone(),
                limiter: Limiter::new(NodeConfig::get().max_download_tasks),
                by_depender: FastDashMap::default(),
                unresolved_reported_at: FastDashMap::default(),
                max_per_depender: (NodeConfig::get().max_download_tasks.get() as usize / 4).max(1),
                #[cfg(test)]
                query_stub: None,
            }),
        }
    }

    // TODO arch: make DagPointFuture less granular
    pub fn peer_schedule(&self) -> &PeerSchedule {
        &self.inner.peer_schedule
    }

    #[cfg(test)]
    fn with_test_query(mut self, limit: u16, stub: StubQuery) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("unshared test downloader");
        inner.limiter = Limiter::new(limit.try_into().unwrap());
        inner.max_per_depender = (limit as usize / 4).max(1);
        inner.query_stub = Some(stub);
        self
    }

    /// 2F unavailable responses lead to invalidation of all referencing points;
    /// retry-only responses are retried in a round-robin fashion.
    ///
    /// Reliable responses either provide the point or report it unavailable.
    /// Unreliable responses also count towards point unavailability.
    pub async fn run(
        &self,
        point_id: &PointId,
        first_depender: Option<PeerId>,
        dependers_rx: mpsc::UnboundedReceiver<PeerId>,
        broadcast_result: oneshot::Receiver<DownloadResult>,
        ctx: DownloadCtx,
    ) -> TaskResult<DownloadResult> {
        let _task_duration = HistogramGuard::begin("tycho_mempool_download_task_time");
        ctx.meter_start(point_id);
        // request point from its signers (any depender is among them as point is already verified)
        let (undone_peers, author_state, updates) = {
            let guard = self.inner.peer_schedule.read();
            let undone_peers = guard.data.peers_state_for(point_id.round.next());
            let author_state = guard.data.peer_state(&point_id.author);
            (undone_peers.clone(), author_state, guard.updates())
        };
        let Ok(peer_count) = PeerCount::try_from(undone_peers.len()) else {
            tracing::warn!(
                round = point_id.round.0,
                "dependency validator set was forgotten"
            );
            return Ok(DownloadResult::NotFound);
        };

        let mut interval = tokio::time::interval(Duration::from_millis(
            ctx.conf().consensus.download_retry_millis.get() as _,
        ));
        // no `interval.reset()`: download starts right after biased receive of all known dependers
        // give equal time to every attempt, ignoring local runtime delays; do not `Burst` requests
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        let mut task = DownloadTask {
            query: DownloadQuery::new(self.inner.dispatcher.clone(), point_id),
            dependers_rx,
            broadcast_result,
            peer_count,
            // this node is +1 to 2F; count every peer uniquely, as they may be removed and resolved
            not_found: FastHashSet::with_capacity(peer_count.majority_of_others()),
            updates,
            // author may be out of current vset for the next to point round (signers round);
            // we'll query him and count 2F unique `NotFound` responses across signers only
            author_out_of_vset: !undone_peers.contains_key(&point_id.author),
            undone_peers: PeerQueue::new(
                (undone_peers.iter()).chain(iter::once((&point_id.author, &author_state))),
            ),
            parse_queue: Vec::with_capacity(peer_count.reliable_minority()),
            downloading: FuturesUnordered::new(),
            interval,
            attempt: 0,
            charge_authors: FastHashSet::from_iter([first_depender.unwrap_or(point_id.author)]),
            #[cfg(test)]
            query_stub: self.inner.query_stub.clone(),
        };
        let mut slices = 0_u32;
        let downloaded = 'download: loop {
            // A later honest referrer can rescue a genuine dependency captured by an
            // early hostile referrer. Charge the dependency author only for a self-referral.
            let mut waiters: FuturesUnordered<BoxFuture<'static, OwnedSemaphorePermit>> =
                FuturesUnordered::new();
            for &author in &task.charge_authors {
                if author != point_id.author
                    || first_depender.is_none()
                    || first_depender == Some(author)
                {
                    self.add_author_waiter(author, &mut waiters);
                }
            }
            let author_permit = loop {
                tokio::select! {
                    biased;
                    result = &mut task.broadcast_result, if !task.broadcast_result.is_terminated() => {
                        if let Ok(result) = result { break 'download result; }
                    }
                    Some(depender) = task.dependers_rx.recv() => {
                        task.add_depender(&depender);
                        if depender != point_id.author && task.charge_authors.insert(depender) {
                            self.add_author_waiter(depender, &mut waiters);
                        }
                    }
                    Some(permit) = waiters.next() => break permit,
                }
            };
            drop(waiters);
            let shared_permit = loop {
                tokio::select! {
                    biased;
                    result = &mut task.broadcast_result, if !task.broadcast_result.is_terminated() => {
                        if let Ok(result) = result { break 'download result; }
                    }
                    Some(depender) = task.dependers_rx.recv() => {
                        task.add_depender(&depender);
                        task.charge_authors.insert(depender);
                    }
                    permit = self.inner.limiter.enter(point_id.round) => break permit,
                }
            };
            let result = task
                .run(&self.inner.peer_schedule, &ctx, DOWNLOAD_SLICE)
                .instrument(ctx.span().clone())
                .await?;
            drop(shared_permit);
            drop(author_permit);
            if let Some(result) = result {
                break result;
            }
            task.downloading.clear();
            task.parse_queue.clear();
            task.undone_peers.cancel_in_flight();
            slices += 1;
            if slices == 3
                && let Some(depender) = first_depender
            {
                let now = Instant::now();
                let mut first_report = false;
                let mut last = self
                    .inner
                    .unresolved_reported_at
                    .entry(depender)
                    .or_insert_with(|| {
                        first_report = true;
                        now
                    });
                if first_report || now.duration_since(*last) >= Duration::from_secs(24 * 60 * 60) {
                    *last = now;
                    self.inner.dispatcher.moderator().report(
                        JournalNetworkEvent::UnresolvedDependency {
                            depender,
                            dependency: *point_id,
                        },
                    );
                }
            }
            tokio::select! {
                result = &mut task.broadcast_result, if !task.broadcast_result.is_terminated() => {
                    if let Ok(result) = result { break 'download result; }
                }
                Some(depender) = task.dependers_rx.recv() => {
                    task.add_depender(&depender);
                    task.charge_authors.insert(depender);
                }
                _ = tokio::time::sleep(DOWNLOAD_COOLDOWN) => {}
            }
        };

        if matches!(downloaded, DownloadResult::NotFound) {
            tracing::warn!(
                parent: ctx.span(),
                "not downloaded",
            );
        }

        Reclaimer::instance().drop(task);

        Ok(downloaded)
    }

    fn add_author_waiter(
        &self,
        author: PeerId,
        waiters: &mut FuturesUnordered<BoxFuture<'static, OwnedSemaphorePermit>>,
    ) {
        let limit = self
            .inner
            .by_depender
            .entry(author)
            .or_insert_with(|| Arc::new(Semaphore::new(self.inner.max_per_depender)))
            .clone();
        waiters.push(Box::pin(async move {
            limit.acquire_owned().await.expect("never closed")
        }));
    }
}

struct DownloadTask {
    query: DownloadQuery,
    dependers_rx: mpsc::UnboundedReceiver<PeerId>,
    broadcast_result: oneshot::Receiver<DownloadResult>,

    peer_count: PeerCount,
    not_found: FastHashSet<PeerId>, // count peers towards `2F` to decide the point is unavailable

    updates: broadcast::Receiver<(PeerId, PeerState)>,

    author_out_of_vset: bool,
    undone_peers: PeerQueue,
    downloading: FuturesUnordered<BoxFuture<'static, QueryFutureOutput<Bytes>>>,

    parse_queue: Vec<(PeerId, Bytes)>,

    interval: Interval,
    attempt: u32,
    charge_authors: FastHashSet<PeerId>,
    #[cfg(test)]
    query_stub: Option<StubQuery>,
}

struct QueryFutureOutput<T> {
    peer_id: PeerId,
    result: Result<DownloadResponse<T>, QueryError>,
}

impl DownloadTask {
    // point's author is a top priority; fallback priority is (any) dependent point's author
    // recursively: every dependency is expected to be signed by 2/3+1
    pub async fn run(
        &mut self,
        peer_schedule: &PeerSchedule,
        ctx: &DownloadCtx,
        slice: Duration,
    ) -> TaskResult<Option<DownloadResult>> {
        // if parse slot is taken - neither create new queries nor increase task limit
        // but continue to poll created queries in order not to cancel them
        let mut parse_slot_taken = false;
        let mut parse_slot: BoxFuture<'_, QueryFutureOutput<ParseResult>> =
            futures_util::future::pending().boxed();

        let deadline = tokio::time::sleep_until((Instant::now() + slice).into());
        tokio::pin!(deadline);

        loop {
            tokio::select! {
                biased; // mandatory priority: signals lifecycle, updates, data lifecycle
                bcast_result = &mut self.broadcast_result, if !self.broadcast_result.is_terminated() => {
                    if let Ok(bcast_result) = bcast_result {
                        break Ok(Some(bcast_result));
                    }
                },
                _ = &mut deadline => break Ok(None),
                Some(depender) = self.dependers_rx.recv() => {
                    self.add_depender(&depender);
                    self.charge_authors.insert(depender);
                },
                update = self.updates.recv() => self.match_peer_updates(update)?,
                Some(out) = self.downloading.next() => {
                    let new_result = match out.result {
                        Ok(DownloadResponse::Defined(bytes)) => {
                            if parse_slot_taken {
                                self.parse_queue.push((out.peer_id, bytes));
                            } else {
                                parse_slot = parse(ctx.rayon(), out.peer_id, bytes);
                                parse_slot_taken = true;
                            }
                            continue;
                        },
                        Ok(DownloadResponse::DefinedNone) => Ok(DownloadResponse::DefinedNone),
                        Ok(DownloadResponse::TryLater) => Ok(DownloadResponse::TryLater),
                        Err(err) => Err(err),
                    };
                    let new_out = QueryFutureOutput {
                        peer_id: out.peer_id,
                        result: new_result,
                    };
                    if let Some(result) = self.inspect(new_out, peer_schedule, ctx) {
                        break Ok(Some(result));
                    } else if self.not_found.len() >= self.peer_count.majority_of_others() {
                        break Ok(Some(DownloadResult::NotFound));
                    } else if !parse_slot_taken {
                        self.download_random(ctx); // keep the current request amount
                    }
                },
                parsed_out = &mut parse_slot, if parse_slot_taken => {
                    if let Some(result) = self.inspect(parsed_out, peer_schedule, ctx) {
                        break Ok(Some(result));
                    } else if self.not_found.len() >= self.peer_count.majority_of_others() {
                        break Ok(Some(DownloadResult::NotFound));
                    }
                    if let Some((peer_id, bytes)) = self.parse_queue.pop() {
                        parse_slot = parse(ctx.rayon(), peer_id, bytes);
                    } else {
                        parse_slot_taken = false;
                    }
                    if !parse_slot_taken {
                        self.download_random(ctx); // keep the current request amount
                    }
                }
                // most rare arm to make progress despite slow responding peers
                _ = self.interval.tick(), if !parse_slot_taken => {
                    // first tick fires immediately
                    self.download_random(ctx);
                    self.attempt = self.attempt.wrapping_add(1);
                },
            }
        }
        // on exit futures are dropped and receivers are cleaned,
        // senders will stay in `DagPointFuture` that owns current task
    }

    fn add_depender(&mut self, peer_id: &PeerId) {
        // may have requested and removed the peer, no panic
        let _ = self.undone_peers.update(peer_id, |status| {
            status.is_independent = false;
        });
    }

    fn download_random(&mut self, ctx: &DownloadCtx) {
        let amount = current_peers(
            self.attempt,
            self.downloading.len(),
            &self.peer_count,
            ctx.conf(),
        );

        for _ in 0..amount {
            let Some(peer_id) = self.undone_peers.take_to_flight(self.attempt) else {
                break;
            };
            let query = self.query.clone();
            #[cfg(test)]
            let stub = self.query_stub.clone();
            self.downloading.push(Box::pin(async move {
                #[cfg(test)]
                let result = match stub {
                    Some(stub) => stub(*query.point_id(), peer_id).await,
                    None => query.send(&peer_id).await,
                };
                #[cfg(not(test))]
                let result = query.send(&peer_id).await;
                QueryFutureOutput { peer_id, result }
            }));
        }
    }

    fn inspect(
        &mut self,
        out: QueryFutureOutput<ParseResult>,
        peer_schedule: &PeerSchedule,
        ctx: &DownloadCtx,
    ) -> Option<DownloadResult> {
        // remove peer status: will not repeat request to the peer in this download task
        enum LastResponse {
            Point(Point),
            IllFormed(Point, EvidenceSigError),
            DefinedNone,
            BadPoint(PointIntegrityError),
            TlError(tl_proto::TlError),
        }

        let mut on_try_later = || {
            if !self.undone_peers.update(&out.peer_id, |status| {
                status.is_in_flight = false;
                status.failed_queries = status.failed_queries.saturating_add(1);
            }) {
                panic!("Coding error: peer not in map {}", out.peer_id.alt());
            };
        };

        let last_response = match out.result {
            Ok(DownloadResponse::Defined(parse_result)) => match parse_result {
                Ok(Ok(Ok(point))) => LastResponse::Point(point),
                Ok(Ok(Err((point, issue)))) => LastResponse::IllFormed(point, issue),
                Ok(Err(bad_point)) => LastResponse::BadPoint(bad_point),
                Err(tl_error) => LastResponse::TlError(tl_error),
            },
            Ok(DownloadResponse::DefinedNone) => LastResponse::DefinedNone,
            Err(QueryError::TlError(tl_error)) => LastResponse::TlError(tl_error),
            Ok(DownloadResponse::TryLater) => {
                on_try_later();
                tracing::trace!(peer = display(out.peer_id.alt()), "try later");
                return None;
            }
            Err(QueryError::Network(network_err)) => {
                on_try_later();
                metrics::counter!("tycho_mempool_download_query_failed_count").increment(1);
                tracing::debug!(
                    peer = display(out.peer_id.alt()),
                    error = display(network_err),
                    "network error",
                );
                return None;
            }
        };

        let Some(status) = self.undone_peers.remove(&out.peer_id) else {
            panic!("no peer {} in map, concurrent download?", out.peer_id.alt());
        };
        assert!(
            status.is_in_flight,
            "peer {} is not in-flight",
            out.peer_id.alt(),
        );

        let mut on_not_found = || {
            let is_extra_author_query =
                self.author_out_of_vset && out.peer_id == self.query.point_id().author;
            if !is_extra_author_query {
                self.not_found.insert(out.peer_id);
                DownloadCtx::meter_not_found();
            }
        };

        match last_response {
            LastResponse::DefinedNone => {
                on_not_found();
                tracing::debug!(
                    peer = display(out.peer_id.alt()),
                    is_depender = (!status.is_independent).then_some(true),
                    "didn't return"
                );
                None
            }
            LastResponse::TlError(tl_error) => {
                on_not_found();
                DownloadCtx::meter_unreliable();
                tracing::warn!(
                    result = display(&tl_error),
                    peer = display(out.peer_id.alt()),
                    "bad response",
                );
                self.query.report(JournalNetworkEvent::BadResponse(
                    out.peer_id,
                    QueryRequestTag::Download,
                    tl_error,
                ));
                None
            }
            LastResponse::BadPoint(bad_point) => {
                // reliable peer won't return unverifiable point
                on_not_found();
                DownloadCtx::meter_unreliable();
                tracing::error!(
                    result = display(&bad_point),
                    peer = display(out.peer_id.alt()),
                    "bad point",
                );
                self.query.report(JournalNetworkEvent::PointIntegrityError(
                    out.peer_id,
                    QueryRequestTag::Download,
                    bad_point,
                ));
                None
            }
            LastResponse::IllFormed(point, _) | LastResponse::Point(point)
                if point.info().key() != self.query.point_id().key() =>
            {
                on_not_found();
                DownloadCtx::meter_unreliable();
                let wrong_id = point.info().id();
                tracing::error!(
                    peer_id = display(out.peer_id.alt()),
                    author = display(wrong_id.author.alt()),
                    round = wrong_id.round.0,
                    digest = display(wrong_id.digest.alt()),
                    "returned wrong point",
                );
                self.query.report(JournalNetworkEvent::ReplacedPoint {
                    peer_id: out.peer_id,
                    requested: *self.query.point_id(),
                    received: *wrong_id,
                });
                None
            }
            LastResponse::IllFormed(point, _) | LastResponse::Point(point)
                if point.info().author() != self.query.point_id().author =>
            {
                // key matches and point is well-signed, so trust its contents
                on_not_found();
                let right_id = point.info().id();
                tracing::error!(
                    peer_id = display(out.peer_id.alt()),
                    wrong_author = display(point.info().author().alt()),
                    author = display(right_id.author.alt()),
                    round = right_id.round.0,
                    digest = display(right_id.digest.alt()),
                    "parent point names wrong author",
                );
                Some(DownloadResult::NotFound)
            }
            LastResponse::IllFormed(point, issue) => {
                tracing::error!(
                    error = display(&issue),
                    point = debug(&point),
                    "downloaded ill-formed"
                );
                let error = VerifyError::IllFormed(IllFormedReason::EvidenceSigError(issue));
                Some(DownloadResult::IllFormed(point, error))
            }
            LastResponse::Point(point) => {
                let bv = BasicVerifier::new(point.info(), &peer_schedule.atomic(), ctx.conf());
                match bv.verify() {
                    Ok(()) => Some(DownloadResult::Verified(point)), // `Some` breaks outer loop
                    Err(error) => {
                        tracing::error!(
                            error = display(&error),
                            point = debug(&point),
                            "downloaded ill-formed"
                        );
                        Some(DownloadResult::IllFormed(point, error))
                    }
                }
            }
        }
    }

    fn match_peer_updates(
        &mut self,
        result: Result<(PeerId, PeerState), RecvError>,
    ) -> TaskResult<()> {
        match result {
            Ok((peer_id, new)) => {
                // may receive updates from other vset, do not panic
                let _ = (self.undone_peers).update(&peer_id, |status| status.state.0 = new);
                Ok(())
            }
            Err(err @ RecvError::Lagged(_)) => {
                tracing::error!(error = display(err), "peer updates");
                Ok(())
            }
            Err(err @ RecvError::Closed) => {
                tracing::error!(error = display(err), "peer updates");
                Err(Cancelled())
            }
        }
    }
}

fn parse(
    rayon: &MempoolRayon,
    peer_id: PeerId,
    bytes: Bytes,
) -> BoxFuture<'_, QueryFutureOutput<ParseResult>> {
    let parse_duration = HistogramGuard::begin("tycho_mempool_engine_parse_point_time");
    rayon
        .run_fifo(|| Point::parse(bytes.into()))
        .map(move |parse_result| {
            drop(parse_duration);
            QueryFutureOutput {
                peer_id,
                result: Ok(DownloadResponse::Defined(parse_result)),
            }
        })
        .boxed()
}

impl DownloadCtx {
    fn meter_unreliable() {
        metrics::counter!("tycho_mempool_download_unreliable_responses").increment(1);
    }

    fn meter_not_found() {
        metrics::counter!("tycho_mempool_download_not_found_responses").increment(1);
    }

    fn meter_start(&self, point_id: &PointId) {
        metrics::counter!("tycho_mempool_download_task_count").increment(1);

        metrics::gauge!("tycho_mempool_download_depth_rounds")
            .set(self.download_max_depth(point_id.round));
    }
}

fn current_peers(
    attempt: u32,
    already_downloading: usize,
    peer_count: &PeerCount,
    conf: &MempoolConfig,
) -> usize {
    let download_peers = conf.consensus.download_peers.get() as usize;
    download_peers
        .saturating_mul(attempt as usize)
        .max(1) // for zero attempt
        .min(peer_count.reliable_minority())
        .saturating_sub(already_downloading)
}

#[cfg(test)]
mod tests {
    use std::array;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tycho_crypto::ed25519::{KeyPair, SecretKey};

    use super::*;
    use crate::effects::{EngineCtx, RoundCtx};
    use crate::intercom::InitPeers;
    use crate::models::{Digest, Round};
    use crate::test_utils::{self, default_test_config};

    #[tokio::test]
    async fn unresolved_dependencies_yield_capacity_without_single_peer_censorship() {
        let peers: [(PeerId, Arc<KeyPair>); 4] = array::from_fn(|i| {
            let keys = KeyPair::from(&SecretKey::from_bytes([i as u8; 32]));
            (PeerId::from(keys.public_key), Arc::new(keys))
        });
        let conf = default_test_config();
        let (schedule, downloader, existing, engine_ctx): (_, _, _, EngineCtx) =
            test_utils::make_engine_parts(&conf, &peers, peers[0].1.clone());
        for (peer, _) in peers.iter().skip(1) {
            schedule.resolve_for_test(peer);
        }
        let round_ctx = RoundCtx::new(&engine_ctx, existing.info().round().next());
        let existing_id = *existing.info().id();
        let existing_bytes = Bytes::copy_from_slice(existing.serialized());
        let one_negative = Digest::random();
        let negative_peer = peers[3].0;
        let hostile_author = peers[1].0;
        let dependency_author = peers[2].0;
        let queries = Arc::new(AtomicUsize::new(0));
        let query_count = queries.clone();
        let stub: StubQuery = Arc::new(move |id, peer| {
            let bytes = existing_bytes.clone();
            let query_count = query_count.clone();
            Box::pin(async move {
                query_count.fetch_add(1, Ordering::Relaxed);
                if id == existing_id {
                    Ok(DownloadResponse::Defined(bytes))
                } else if id.digest == one_negative && peer == negative_peer {
                    Ok(DownloadResponse::DefinedNone)
                } else {
                    Ok(DownloadResponse::TryLater)
                }
            })
        });
        let downloader = downloader.with_test_query(4, stub);
        let mut hostile = Vec::new();
        for i in 0..6 {
            let id = PointId {
                round: existing_id.round.next().next(),
                author: dependency_author,
                digest: if i == 0 {
                    one_negative
                } else {
                    Digest::random()
                },
            };
            let downloader = downloader.clone();
            let ctx = DownloadCtx::new(&round_ctx, &id);
            hostile.push(tokio::spawn(async move {
                let (_tx, rx) = mpsc::unbounded_channel();
                let (_broadcast_tx, broadcast_rx) = oneshot::channel();
                downloader
                    .run(&id, Some(hostile_author), rx, broadcast_rx, ctx)
                    .await
            }));
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(queries.load(Ordering::Relaxed) > 6);
        assert!(hostile.iter().all(|task| !task.is_finished()));
        let held = 4 - downloader.inner.limiter.available_for_test();
        assert!(held <= 1);
        eprintln!(
            "held_slots={held} queries={}",
            queries.load(Ordering::Relaxed)
        );

        let (_tx, rx) = mpsc::unbounded_channel();
        let (_broadcast_tx, broadcast_rx) = oneshot::channel();
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            downloader.run(
                &existing_id,
                Some(dependency_author),
                rx,
                broadcast_rx,
                DownloadCtx::new(&round_ctx, &existing_id),
            ),
        )
        .await
        .expect("existing point must not wait behind forged dependencies")
        .unwrap();
        assert!(matches!(result, DownloadResult::Verified(_)));
        eprintln!("existing_download_ms={}", started.elapsed().as_millis());
        for task in hostile {
            task.abort();
        }
    }

    #[tokio::test]
    async fn later_referrer_rescues_captured_download_and_broadcast_wakes_waiter() {
        let peers: [(PeerId, Arc<KeyPair>); 4] = array::from_fn(|i| {
            let keys = KeyPair::from(&SecretKey::from_bytes([i as u8; 32]));
            (PeerId::from(keys.public_key), Arc::new(keys))
        });
        let conf = default_test_config();
        let (schedule, downloader, existing, engine_ctx) =
            test_utils::make_engine_parts(&conf, &peers, peers[0].1.clone());
        for (peer, _) in peers.iter().skip(1) {
            schedule.resolve_for_test(peer);
        }
        let existing_id = *existing.info().id();
        let bytes = Bytes::copy_from_slice(existing.serialized());
        let stub: StubQuery = Arc::new(move |id, _| {
            let bytes = bytes.clone();
            Box::pin(async move {
                if id == existing_id {
                    Ok(DownloadResponse::Defined(bytes))
                } else {
                    Ok(DownloadResponse::TryLater)
                }
            })
        });
        let downloader = downloader.with_test_query(4, stub);
        let round_ctx = RoundCtx::new(&engine_ctx, existing_id.round.next());
        let hostile_author = peers[1].0;
        let honest_author = peers[2].0;
        let mut hostile = Vec::new();
        for _ in 0..6 {
            let id = PointId {
                round: existing_id.round.next(),
                author: peers[3].0,
                digest: Digest::random(),
            };
            let downloader = downloader.clone();
            let ctx = DownloadCtx::new(&round_ctx, &id);
            hostile.push(tokio::spawn(async move {
                let (_tx, rx) = mpsc::unbounded_channel();
                let (_btx, brx) = oneshot::channel();
                downloader
                    .run(&id, Some(hostile_author), rx, brx, ctx)
                    .await
            }));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        let (tx, rx) = mpsc::unbounded_channel();
        let (_btx, brx) = oneshot::channel();
        let downloader_clone = downloader.clone();
        let ctx = DownloadCtx::new(&round_ctx, &existing_id);
        let captured = tokio::spawn(async move {
            downloader_clone
                .run(&existing_id, Some(hostile_author), rx, brx, ctx)
                .await
        });
        tx.send(honest_author).unwrap();
        let result = tokio::time::timeout(Duration::from_millis(200), captured)
            .await
            .expect("second referrer must rescue the download")
            .unwrap()
            .unwrap();
        assert!(matches!(result, DownloadResult::Verified(_)));
        assert!(hostile.iter().all(|task| !task.is_finished()));

        let missing_id = PointId {
            round: existing_id.round.next(),
            author: peers[3].0,
            digest: Digest::random(),
        };
        let (_tx, rx) = mpsc::unbounded_channel();
        let (btx, brx) = oneshot::channel();
        let downloader_clone = downloader.clone();
        let ctx = DownloadCtx::new(&round_ctx, &missing_id);
        let pending = tokio::spawn(async move {
            downloader_clone
                .run(&missing_id, Some(hostile_author), rx, brx, ctx)
                .await
        });
        btx.send(DownloadResult::Verified(existing)).ok();
        let result = tokio::time::timeout(Duration::from_millis(100), pending)
            .await
            .expect("broadcast must wake a queued download")
            .unwrap()
            .unwrap();
        assert!(matches!(result, DownloadResult::Verified(_)));
        // A validator's own previous point must still be downloadable when it is
        // the only referrer; this spends that same validator's quota.
        let (_tx, rx) = mpsc::unbounded_channel();
        let (_btx, brx) = oneshot::channel();
        let own_result = tokio::time::timeout(
            Duration::from_millis(200),
            downloader.run(
                &existing_id,
                Some(existing_id.author),
                rx,
                brx,
                DownloadCtx::new(&round_ctx, &existing_id),
            ),
        )
        .await
        .expect("self-referring dependency must not wait for another author")
        .unwrap();
        assert!(matches!(own_result, DownloadResult::Verified(_)));
        for task in hostile {
            task.abort();
        }
    }

    #[tokio::test]
    async fn hundred_validator_catch_up_uses_more_than_eight_author_slots() {
        let peers: [(PeerId, Arc<KeyPair>); 100] = array::from_fn(|i| {
            let keys = KeyPair::from(&SecretKey::from_bytes([i as u8; 32]));
            (PeerId::from(keys.public_key), Arc::new(keys))
        });
        let conf = default_test_config();
        let (schedule, downloader, existing, engine_ctx) =
            test_utils::make_engine_parts(&conf, &peers, peers[0].1.clone());
        for (peer, _) in peers.iter().skip(1) {
            schedule.resolve_for_test(peer);
        }
        let existing_id = *existing.info().id();
        let bytes = Bytes::copy_from_slice(existing.serialized());
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let stub: StubQuery = Arc::new({
            let active = active.clone();
            let peak = peak.clone();
            move |_, _| {
                let active = active.clone();
                let peak = peak.clone();
                let bytes = bytes.clone();
                Box::pin(async move {
                    let current = active.fetch_add(1, Ordering::Relaxed) + 1;
                    peak.fetch_max(current, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    active.fetch_sub(1, Ordering::Relaxed);
                    Ok(DownloadResponse::Defined(bytes))
                })
            }
        });
        let downloader = downloader.with_test_query(250, stub);
        let round_ctx = RoundCtx::new(&engine_ctx, existing_id.round.next());
        let started = Instant::now();
        let referring_author = peers[1].0;
        let downloads = (0..67).map(|_| {
            let downloader = downloader.clone();
            let ctx = DownloadCtx::new(&round_ctx, &existing_id);
            async move {
                let (_tx, rx) = mpsc::unbounded_channel();
                let (_btx, brx) = oneshot::channel();
                downloader
                    .run(&existing_id, Some(referring_author), rx, brx, ctx)
                    .await
            }
        });
        let results = tokio::time::timeout(
            Duration::from_secs(2),
            futures_util::future::join_all(downloads),
        )
        .await
        .expect("honest catch-up must finish");
        assert!(
            results
                .into_iter()
                .all(|result| matches!(result, Ok(DownloadResult::Verified(_))))
        );
        assert!(
            peak.load(Ordering::Relaxed) > 8,
            "peak={}",
            peak.load(Ordering::Relaxed)
        );
        eprintln!(
            "catch_up_67_ms={} peak_queries={}",
            started.elapsed().as_millis(),
            peak.load(Ordering::Relaxed)
        );
    }

    #[tokio::test]
    async fn losing_author_waiters_release_quotas_during_download() {
        let peers: [(PeerId, Arc<KeyPair>); 4] = array::from_fn(|i| {
            let keys = KeyPair::from(&SecretKey::from_bytes([i as u8; 32]));
            (PeerId::from(keys.public_key), Arc::new(keys))
        });
        let conf = default_test_config();
        let (schedule, downloader, existing, engine_ctx) =
            test_utils::make_engine_parts(&conf, &peers, peers[0].1.clone());
        for (peer, _) in peers.iter().skip(1) {
            schedule.resolve_for_test(peer);
        }
        let stub: StubQuery = Arc::new(|_, _| Box::pin(std::future::pending()));
        let downloader = downloader.with_test_query(8, stub);
        let id = *existing.info().id();
        let round_ctx = RoundCtx::new(&engine_ctx, id.round.next());
        let referring_authors = [peers[1].0, peers[2].0, peers[3].0];
        let blocked_quota = Arc::new(Semaphore::new(2));
        downloader
            .inner
            .by_depender
            .insert(referring_authors[1], blocked_quota.clone());
        let blocked_permits = blocked_quota.clone().acquire_many_owned(2).await.unwrap();

        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(referring_authors[1]).unwrap();
        let (_btx, brx) = oneshot::channel();
        let first_referrer = referring_authors[0];
        let running = tokio::spawn({
            let downloader = downloader.clone();
            let ctx = DownloadCtx::new(&round_ctx, &id);
            async move {
                downloader
                    .run(&id, Some(first_referrer), rx, brx, ctx)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_millis(100), async {
            while downloader.inner.limiter.available_for_test() != 7 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("download must acquire the free author's quota");
        assert_eq!(
            downloader
                .inner
                .by_depender
                .get(&first_referrer)
                .unwrap()
                .available_permits(),
            1
        );
        drop(blocked_permits);
        tokio::task::yield_now().await;
        assert_eq!(
            blocked_quota.available_permits(),
            2,
            "losing queued waiter must not take a returned permit"
        );
        running.abort();
        assert!(running.await.is_err());

        // Six downloads can use three honest referrers' two-slot quotas and
        // occupy six of eight shared slots at once.
        let mut running = Vec::new();
        for _ in 0..6 {
            let (tx, rx) = mpsc::unbounded_channel();
            tx.send(referring_authors[1]).unwrap();
            tx.send(referring_authors[2]).unwrap();
            let (_btx, brx) = oneshot::channel();
            let downloader = downloader.clone();
            let ctx = DownloadCtx::new(&round_ctx, &id);
            running.push(tokio::spawn(async move {
                downloader
                    .run(&id, Some(first_referrer), rx, brx, ctx)
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_millis(100), async {
            while downloader.inner.limiter.available_for_test() > 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("honest downloads must exceed one author's two-slot quota");
        let available: usize = referring_authors
            .iter()
            .map(|author| {
                downloader
                    .inner
                    .by_depender
                    .get(author)
                    .unwrap()
                    .available_permits()
            })
            .sum();
        assert_eq!(
            available, 0,
            "each download holds exactly one author permit"
        );
        for task in running {
            task.abort();
        }
    }

    #[tokio::test]
    async fn independent_negative_responses_finish_missing_dependency() {
        let peers: [(PeerId, Arc<KeyPair>); 4] = array::from_fn(|i| {
            let keys = KeyPair::from(&SecretKey::from_bytes([i as u8; 32]));
            (PeerId::from(keys.public_key), Arc::new(keys))
        });
        let conf = default_test_config();
        let (schedule, downloader, genesis, engine_ctx) =
            test_utils::make_engine_parts(&conf, &peers, peers[0].1.clone());
        for (peer, _) in peers.iter().skip(1) {
            schedule.resolve_for_test(peer);
        }
        let negative_peers = [peers[1].0, peers[2].0];
        let stub: StubQuery = Arc::new(move |_, peer| {
            Box::pin(async move {
                if negative_peers.contains(&peer) {
                    Ok(DownloadResponse::DefinedNone)
                } else {
                    Ok(DownloadResponse::TryLater)
                }
            })
        });
        let downloader = downloader.with_test_query(4, stub);
        let id = PointId {
            round: genesis.info().round().next().next(),
            author: peers[1].0,
            digest: Digest::random(),
        };
        let round_ctx = RoundCtx::new(&engine_ctx, id.round);
        let (_tx, rx) = mpsc::unbounded_channel();
        let (_broadcast_tx, broadcast_rx) = oneshot::channel();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            downloader.run(
                &id,
                Some(peers[3].0),
                rx,
                broadcast_rx,
                DownloadCtx::new(&round_ctx, &id),
            ),
        )
        .await
        .expect("two independent negatives must terminate")
        .unwrap();
        assert!(matches!(result, DownloadResult::NotFound));
    }

    #[tokio::test]
    async fn forgotten_epoch_does_not_panic_download() {
        let peers: [(PeerId, Arc<KeyPair>); 4] = array::from_fn(|i| {
            let keys = KeyPair::from(&SecretKey::from_bytes([i as u8; 32]));
            (PeerId::from(keys.public_key), Arc::new(keys))
        });
        let conf = default_test_config();
        let (schedule, downloader, genesis, engine_ctx) =
            test_utils::make_engine_parts(&conf, &peers, peers[0].1.clone());
        let id = PointId {
            round: genesis.info().round().next(),
            author: peers[1].0,
            digest: Digest::random(),
        };
        assert_eq!(
            schedule.read().data.peers_state_for(id.round.next()).len(),
            4
        );
        for start in [10, 20, 30] {
            let mut next = InitPeers::new(peers.iter().map(|(peer, _)| *peer).collect());
            next.curr_start_round = start;
            schedule.set_peers(&next);
            schedule.apply_scheduled(Round(start));
        }
        assert_eq!(
            schedule.read().data.peers_state_for(id.round.next()).len(),
            0
        );
        let round_ctx = RoundCtx::new(&engine_ctx, Round(30));
        let (_tx, rx) = mpsc::unbounded_channel();
        let (_broadcast_tx, broadcast_rx) = oneshot::channel();
        let result = downloader
            .run(
                &id,
                Some(peers[2].0),
                rx,
                broadcast_rx,
                DownloadCtx::new(&round_ctx, &id),
            )
            .await
            .unwrap();
        assert!(matches!(result, DownloadResult::NotFound));
    }

    #[test]
    fn linear_basic() {
        let expected_to_add = [1, 2, 4, 6, 8, 10, 11, 11];
        let already_downloading = 0;
        let peer_count = PeerCount::try_from(30).expect("must be enough");

        test_impl(expected_to_add, already_downloading, peer_count);
    }

    #[test]
    fn linear_already_downloading() {
        let expected_to_add = [0, 0, 1, 3, 5, 7, 8, 8];
        let already_downloading = 3;
        let peer_count = PeerCount::try_from(30).expect("must be enough");

        test_impl(expected_to_add, already_downloading, peer_count);
    }

    fn test_impl<const N: usize>(
        expected: [usize; N],
        already_downloading: usize,
        peer_count: PeerCount,
    ) {
        let merged_conf = default_test_config();

        let actual: [usize; N] = std::array::from_fn(|attempt| {
            current_peers(
                attempt as u32,
                already_downloading,
                &peer_count,
                &merged_conf.conf,
            )
        });

        assert_eq!(expected, actual);
    }
}
