use std::cmp;
use std::sync::Arc;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use tracing::Instrument;
use tycho_network::PeerId;
use tycho_util::FastHashSet;
use tycho_util::metrics::HistogramGuard;

use crate::dag::dag_location::DagLocation;
use crate::dag::dag_point_future::WeakDagPointFuture;
use crate::dag::{DagRound, RequireRegularPoints, Wave, WeakDagRound};
use crate::effects::{AltFormat, Ctx, TaskResult, ValidateCtx};
use crate::engine::MempoolConfig;
use crate::intercom::{Downloader, PeerSchedule, PeerScheduleStateless};
use crate::models::{
    AnchorStageRole, Cert, CertDirectDeps, DagPoint, EvidenceSigError, IndirectLink, PeerCount,
    PointId, PointInfo, PointMap, Round, StructureIssue, Through, UnixTime,
};
use crate::storage::MempoolStore;
// Note on equivocation.
// Detected point equivocation does not invalidate the point, it just
// prevents us (as a reliable peer) from returning our signature to the author.
// Such a point may be included in our next "includes" or "witnesses",
// but neither its inclusion nor omitting is required: as we don't
// return our signature, our dependencies cannot be validated against it.
// Equally, we immediately stop communicating with the equivocating node,
// without invalidating any of its points (no matter historical or future).
// We will not sign the proof for equivocated point as we ban the author on network layer.
// Anyway, no more than one of equivocated points may become a vertex.

pub struct Verifier;

#[derive(thiserror::Error, Debug)]
pub enum VerifyError {
    #[error("cannot verify: {0}")]
    Fail(UninitVset),
    #[error("ill-formed: {0}")]
    IllFormed(IllFormedReason),
}

#[derive(Debug)]
pub enum ValidateResult {
    IllFormed(IllFormedReason),
    Invalid(InvalidReason),
    TransInvalid(InvalidDependency),
    Valid,
}

#[derive(thiserror::Error, Debug)]
#[error("uninit {:?} peer set of {} len at round {}", .0.2, .0.0, .0.1.0)]
pub struct UninitVset(pub (usize, Round, PointMap));

#[derive(thiserror::Error, Debug, Clone)]
pub enum IllFormedReason {
    /// Flag is preserved across restarts, because only non-final are subjects to `FixHistory`
    #[error("ill-formed after load from DB{}", if *.is_final { ": final" } else { "" },)]
    AfterLoadFromDb { is_final: bool },
    #[error("{0}")]
    EvidenceSigError(EvidenceSigError),
    #[error("point before genesis cannot exist in this overlay")]
    BeforeGenesis,
    #[error("author is not scheduled: outdated vset or author out of vset")]
    UnknownAuthor,
    #[error("Pretends to be genesis")]
    FalseGenesis,
    #[error("too large payload: {0} bytes")]
    TooLargePayload(u32),
    #[error("structure issue: {0}")]
    Structure(StructureIssue),
    #[error("too many sticky anchors: {0}")]
    TooManyStickyAnchors(u8),
    #[error("wrong last sticky sequence flag")]
    BadLastStickyFlag,
    #[error("links anchor across genesis")]
    LinksAcrossGenesis,
    #[error("{0:?} peer map must be empty")]
    MustBeEmpty(PointMap),
    #[error("unknown peers in {:?} map: {}", .0.1, .0.0.as_slice().alt())]
    UnknownPeers((Vec<PeerId>, PointMap)),
    #[error("unknown peers in anchor {0:?} link target")]
    UnknownPeerInAnchorLink(AnchorStageRole),
    #[error("{} peers is not enough in {:?} map for 3F+1={}", .0.0, .0.2, .0.1.full())]
    LackOfPeers((usize, PeerCount, PointMap)),
    // Errors below are thrown from `validate()` because they require DagRound
    #[error("point was required to be regular in front of vset change")]
    NotRegular,
    #[error("bad wave link; is_leader={0}")]
    BadWaveLink(bool),
}

#[derive(thiserror::Error, Debug, Clone)]
pub enum InvalidReason {
    #[error("after load from DB ({} dag round)", if *has_dag_round { "has" } else { "no" })]
    AfterLoadFromDb { has_dag_round: bool },
    #[error("cannot validate point, no {0:?} round in DAG")]
    NoRoundInDag(PointMap),
    #[error("cannot validate point, dependency was dropped with its round")]
    DependencyRoundDropped,
    #[error("point must be either a trigger or sticky after an anchor proof")]
    NotTrigger(PointId),
    #[error("terminal trigger follows non-final proof {:?}", .0.alt())]
    TerminalTriggerBeforeLastProof(PointId),
    #[error("time is not greater than in prev point {:?}", .0.alt())]
    TimeNotGreaterThanInPrevPoint(PointId),
    #[error("anchor proof does not inherit time from its candidate {:?}", .0.alt())]
    AnchorProofDoesntInheritAnchorTime(PointId),
    #[error("anchor time is not inherited from anchor proof {:?}", .0.alt())]
    AnchorTimeNotInheritedFromProof(PointId),
    #[error("must have referenced prev point {:?}", .0.alt())]
    MustHaveReferencedPrevPoint(PointId),
    #[error("must have skipped round after {:?}", .0.alt())]
    MustHaveSkippedRound(PointId),
    #[error("dependency time too far in future: {:?}", .0.alt())]
    DependencyTimeTooFarInFuture(PointId),
    #[error("newer anchor {:?} in dependency {:?}", .0.0, .0.1.alt())]
    NewerAnchorInDependency((AnchorStageRole, PointId)),
    #[error("anchor link doesn't point to {0:?}")]
    AnchorLink((AnchorStageRole, PointId)),
    #[error("anchor {0:?} links to other role")]
    AnchorLinkRole((AnchorStageRole, PointId)),
    #[error("anchor {:?} link leads to other destination through {:?}", .0.0, .0.1.alt())]
    AnchorLinkBadPath((AnchorStageRole, PointId)),
    #[error("bad sticky sequence after {:?}: previous {:?}, current {}", .0.0.alt(), .0.1, .0.2)]
    BadStickySequence((PointId, Option<u8>, u8)),
    #[error("anchor_proof not inherited from {}{:?}", if .0.1 {"trigger "} else {""}, .0.0.alt())]
    TriggerProofMismatch((PointId, bool)), // `false` for link source, `true` for link target
    #[error("dependency ill-formed {:?}: {}", .0.0.alt(), .0.1)]
    DepIllFormed((PointId, IllFormedReason)),
    #[error("dependency not found {:?}", .0.alt())]
    DepNotFound(PointId),
}

impl IllFormedReason {
    pub fn is_final(&self) -> bool {
        match self {
            Self::AfterLoadFromDb { is_final } => *is_final,
            Self::EvidenceSigError(_) => true,
            _ => false,
        }
    }
}

impl InvalidReason {
    /// root cause is because of no dag round: such points should not be a ban reason
    pub fn has_dag_round(&self) -> bool {
        match self {
            Self::AfterLoadFromDb { has_dag_round } => *has_dag_round,
            Self::NoRoundInDag(_) | Self::DependencyRoundDropped => false,
            _ => true,
        }
    }
}

#[derive(Clone)]
pub struct InvalidDependency {
    pub link: IndirectLink,
    pub reason: InvalidReason,
}

impl std::fmt::Debug for InvalidDependency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid dependency link {:?}: ", self.link.alt())?;
        std::fmt::Display::fmt(&self.reason, f)
    }
}

// If any round exceeds dag rounds, the arg point @ r+0 is considered valid by itself.
// Any point @ r+0 will be committed, only if it has valid proof @ r+1
// included into valid anchor chain, i.e. validated by consensus.
impl Verifier {
    /// must be called iff [`BasicVerifier::verify`] succeeded
    ///
    /// We do not require the whole `Point` to avoid OOM as during sync Dag can grow large.
    pub async fn validate(
        info: PointInfo,        // @ r+0
        r_0_weak: WeakDagRound, // r+0
        downloader: Downloader,
        store: MempoolStore,
        cert: Cert,
        ctx: ValidateCtx,
    ) -> TaskResult<ValidateResult> {
        let _task_duration = HistogramGuard::begin("tycho_mempool_verifier_validate_time");
        let entered_span = ctx.span().clone().entered();
        let peer_schedule = downloader.peer_schedule();

        match info.round().cmp(&ctx.conf().genesis_round) {
            cmp::Ordering::Less => {
                panic!("Coding error: can only validate points older than genesis")
            }
            cmp::Ordering::Equal => {
                // for genesis point it's sufficient to be well-formed and pass integrity check,
                // it cannot be validated against AnchorStage (as it knows nothing about genesis)
                // and cannot contain dependencies
                return ctx.validated(&cert, ValidateResult::Valid);
            }
            cmp::Ordering::Greater => {} // peer usage is already verified
        }

        let r_0 = r_0_weak.upgrade();

        if let Some(reason) = Self::check_ill_formed(&info, r_0.as_ref(), peer_schedule, ctx.conf())
        {
            return ctx.validated(&cert, ValidateResult::IllFormed(reason));
        }

        let Some(r_0) = r_0 else {
            let reason = InvalidReason::NoRoundInDag(PointMap::Evidence);
            return ctx.validated(&cert, ValidateResult::Invalid(reason));
        };
        assert_eq!(
            r_0.round(),
            info.round(),
            "Coding error: dag round mismatches point round"
        );

        // dont overwrite value if Some - use `get_or_insert()`
        let mut invalid_reason = None;

        let Some(r_1) = r_0.prev().upgrade() else {
            let reason = invalid_reason.unwrap_or(InvalidReason::NoRoundInDag(PointMap::Includes));
            return ctx.validated(&cert, ValidateResult::Invalid(reason));
        };
        let r_2_opt = r_1.prev().upgrade();

        let (mut deps_and_prev, cert_deps, prev_point_cert) =
            Self::spawn_direct_deps(&info, &r_1, r_2_opt.as_ref(), &downloader, &store, &ctx);

        // move strong prev point cert: don't hold it across await
        if let Some(prev_point_cert) = prev_point_cert {
            // point well-formedness is enough to act as a carrier for the majority of signatures
            prev_point_cert.certify(ctx.conf());
        }
        cert.set_deps(cert_deps);

        if r_2_opt.is_none() && !info.witness().is_empty() {
            _ = invalid_reason.get_or_insert(InvalidReason::NoRoundInDag(PointMap::Witness));
        }

        // other versions are checked only if there is no prev digest in point
        if info.prev_digest().is_none() {
            deps_and_prev.extend(
                // peer has to jump over a round if it could not produce valid point in prev loc
                r_1.view(info.author(), Self::all_versions)
                    .unwrap_or_default(),
            );
        }

        let mut latest_invalid_dep = None;

        let is_valid_fut = Self::check_valid(
            &info,
            deps_and_prev,
            &mut latest_invalid_dep,
            r_0.require_regular_points(),
            ctx.conf(),
        )
        .instrument(entered_span.exit());

        // drop strong links before await
        drop((r_0, r_1, r_2_opt));

        if let Some(reason) = is_valid_fut.await? {
            _ = invalid_reason.get_or_insert(reason);
        } else {
            let indirect_fut = Self::check_indirect_links(
                &info,
                &mut latest_invalid_dep,
                &r_0_weak,
                &downloader,
                &store,
                &ctx,
            )
            .instrument(ctx.span().clone());

            if let Some(reason) = indirect_fut.await? {
                _ = invalid_reason.get_or_insert(reason);
            }
        }

        let valid_result = if let Some(reason) = invalid_reason {
            ValidateResult::Invalid(reason)
        } else if let Some(inv_dep) = latest_invalid_dep {
            ValidateResult::TransInvalid(inv_dep)
        } else {
            ValidateResult::Valid
        };

        ctx.validated(&cert, valid_result)
    }

    fn check_ill_formed(
        info: &PointInfo,
        point_round: Option<&DagRound>,
        peer_schedule: &PeerSchedule,
        conf: &MempoolConfig,
    ) -> Option<IllFormedReason> {
        let (require_regular_points, is_leader) = match &point_round {
            Some(dag_round) => {
                let is_leader = (dag_round.leader()).is_some_and(|leader| leader == info.author());
                (dag_round.require_regular_points(), is_leader)
            }
            None => {
                let guard = peer_schedule.atomic();
                let require_regular_points = guard.require_regular_points(info.round());
                let wave = Wave::new(info.round(), &guard, conf);
                drop(guard);
                let is_leader = wave.leader().is_some_and(|leader| leader == info.author());
                (require_regular_points, is_leader)
            }
        };
        if require_regular_points.0 {
            (!info.is_regular()).then_some(IllFormedReason::NotRegular)
        } else {
            // Proof role introduces scheduled authority; `validate()` recursively checks that
            // later points inherit proof and trigger ids through (in)direct links.
            (!info.is_wave_link_ok(is_leader)).then_some(IllFormedReason::BadWaveLink(is_leader))
        }
    }

    fn all_versions(dag_location: &DagLocation) -> Vec<WeakDagPointFuture> {
        let mut others = Vec::with_capacity(dag_location.versions.len());
        for shared in dag_location.versions.values() {
            others.push(shared.downgrade());
        }
        others
    }

    fn spawn_direct_deps(
        info: &PointInfo,           // @ r+0
        r_1: &DagRound,             // r-1
        r_2_opt: Option<&DagRound>, // r-2
        downloader: &Downloader,
        store: &MempoolStore,
        ctx: &ValidateCtx,
    ) -> (
        FuturesUnordered<WeakDagPointFuture>,
        CertDirectDeps,
        Option<Cert>,
    ) {
        let direct_deps = FuturesUnordered::new();

        let mut prev_point_cert = None;

        // allocate a bit more so it's unlikely to grow during certify procedure
        let mut cert_deps = CertDirectDeps {
            includes: Vec::with_capacity(info.includes().len()),
            witness: Vec::with_capacity(info.witness().len()),
        };

        let point_author = info.author();

        // populate witness before includes: their round is less
        if let Some(r_2) = r_2_opt {
            for (author, digest) in info.witness() {
                let (dep, cert) =
                    r_2.add_dependency(author, digest, point_author, downloader, store, ctx);

                cert_deps.witness.push((*digest, cert));
                direct_deps.push(dep);
            }
        }

        // integrity check passed, so includes contain author's prev point proof
        for (author, digest) in info.includes() {
            let (dep, cert) =
                r_1.add_dependency(author, digest, point_author, downloader, store, ctx);

            if author == point_author
                && let Some(prev_digest) = info.prev_digest()
                && digest == prev_digest
            {
                prev_point_cert = cert.upgrade();
            }

            cert_deps.includes.push((*digest, cert));
            direct_deps.push(dep);
        }

        (direct_deps, cert_deps, prev_point_cert)
    }

    /// check only direct dependencies and location for previous point (let it jump over round)
    async fn check_valid(
        info: &PointInfo,
        mut deps_and_prev: FuturesUnordered<WeakDagPointFuture>,
        latest_invalid_dep: &mut Option<InvalidDependency>,
        require_regular_points: RequireRegularPoints,
        conf: &MempoolConfig,
    ) -> TaskResult<Option<InvalidReason>> {
        let prev_digest_in_point = info.prev_digest();
        let prev_round = info.round().prev();

        // Indirect dependencies may be evicted from memory and not participate in this check,
        // but validity of direct dependencies ('links through') ensures inclusion chain is valid.
        // If point under validation is so old, that any dependency download fails,
        // it will not be referenced by the current peer anyway, and it's ok to mark it as invalid
        // until the current peer makes a gap in its far outdated DAG.
        let anchor_links = AnchorStageRole::ALL.map(|role| {
            let target = info.anchor(role).target().id();
            let source = info.anchor(role).source().id();
            (role, target, source)
        });

        let max_allowed_dep_time =
            info.time() + UnixTime::from_millis(conf.consensus.clock_skew_millis.get() as _);

        let mut invalid_reason = None;

        // join all dependencies despite the reason to invalidate the point is found
        while let Some(task_result) = deps_and_prev.next().await {
            let Some(dag_point) = task_result? else {
                if invalid_reason.is_none() {
                    invalid_reason = Some(InvalidReason::DependencyRoundDropped);
                }
                break;
            };
            let dep_id = *dag_point.id();

            let is_prev_point = if dep_id.round == prev_round && dep_id.author == info.author() {
                match prev_digest_in_point {
                    Some(prev_digest_in_point) if prev_digest_in_point == dag_point.digest() => {
                        // we validate a point that is a well-formed certificate for the previous,
                        // so we must have already marked the prev as certified
                        assert!(
                            dag_point.is_certified(),
                            "prev point was not marked as certified, Cert is broken"
                        );
                        true
                    }
                    None => {
                        match dag_point {
                            DagPoint::Valid(valid) => {
                                // a requirement to reference the first resolved is reproducible;
                                // if the current point is certifying, then it's prev point
                                // is supported by majority, and we can't invalidate the current
                                if valid.is_first_valid() {
                                    invalid_reason =
                                        Some(InvalidReason::MustHaveReferencedPrevPoint(dep_id));
                                } // else: will not throw err only when first valid is referenced
                            }
                            DagPoint::TransInvalid(_)
                            | DagPoint::Invalid(_)
                            | DagPoint::IllFormed(_) => {
                                invalid_reason = Some(InvalidReason::MustHaveSkippedRound(dep_id));
                            }
                            DagPoint::NotFound(not_found) => {
                                if not_found.is_certified() {
                                    invalid_reason =
                                        Some(InvalidReason::MustHaveReferencedPrevPoint(dep_id));
                                } // else: skip, because it may be some other point's dependency
                            }
                        }
                        continue;
                    }
                    Some(_) => continue, // it's not among point dependencies
                }
            } else {
                false
            };

            let dep = match Self::dependency(latest_invalid_dep, &dag_point, None, prev_round, conf)
            {
                Ok(dep) => dep,
                Err(reason) => {
                    invalid_reason = Some(reason);
                    continue; // invalidating deps (ill and not found) are not checked against
                }
            };

            if is_prev_point
                && let Some(reason) = Self::is_proof_ok(info, dep, require_regular_points)
            {
                invalid_reason = Some(reason);
            }

            if dep.time() > max_allowed_dep_time {
                // dependency time may exceed those in point only by a small value from config
                invalid_reason = Some(InvalidReason::DependencyTimeTooFarInFuture(dep_id));
            }

            for &(role, target_id, _) in &anchor_links {
                if dep.anchor(role).top().round() > target_id.round {
                    invalid_reason = Some(InvalidReason::NewerAnchorInDependency((role, dep_id)));
                }
            }

            for &(role, target_id, _) in &anchor_links {
                if dep_id != target_id {
                    continue;
                }
                if !dep.is_anchor_stage(role) {
                    invalid_reason = Some(InvalidReason::AnchorLink((role, dep_id)));
                    continue;
                }
                match role {
                    AnchorStageRole::Proof => {
                        if let Some((sticky_anchors, _)) = info.sticky_anchors()
                            && sticky_anchors > 0
                        {
                            let prev_sticky = dep.sticky_anchors().map(|(seq_no, _)| seq_no);
                            let is_sticky_sequence_ok = sticky_anchors
                                <= conf.consensus.sticky_anchors
                                && prev_sticky
                                    .and_then(|seq_no| seq_no.checked_add(1))
                                    .is_some_and(|next| next == sticky_anchors);

                            if !is_sticky_sequence_ok {
                                let tuple = (dep_id, prev_sticky, sticky_anchors);
                                invalid_reason = Some(InvalidReason::BadStickySequence(tuple));
                            }
                        }
                    }
                    AnchorStageRole::Trigger => {
                        if let Some(reason) = Self::check_trigger_proof(info, dep, true) {
                            invalid_reason = Some(reason);
                        }
                    }
                }
            }

            for (role, target_id, source_id) in anchor_links {
                if dep_id != source_id {
                    continue;
                }
                if dep.anchor(role).top().id() != target_id {
                    invalid_reason = Some(InvalidReason::AnchorLinkBadPath((role, dep_id)));
                }
                match role {
                    AnchorStageRole::Proof => {
                        if !info.is_anchor_proof() && dep.anchor_time() != info.anchor_time() {
                            // exclusion: anchor proof inherits time from candidate (its prev point)
                            invalid_reason =
                                Some(InvalidReason::AnchorTimeNotInheritedFromProof(dep_id));
                        }
                    }
                    AnchorStageRole::Trigger => {
                        if dep_id != target_id
                            && let Some(reason) = Self::check_trigger_proof(info, dep, false)
                        {
                            invalid_reason = Some(reason);
                        }
                    }
                }
            }
        }

        Ok(invalid_reason)
    }

    async fn check_indirect_links(
        info: &PointInfo, // @ r+0
        latest_invalid_dep: &mut Option<InvalidDependency>,
        r_0: &WeakDagRound, // r+0
        downloader: &Downloader,
        store: &MempoolStore,
        ctx: &ValidateCtx,
    ) -> TaskResult<Option<InvalidReason>> {
        let mut rev_sorted = info.indirect_anchor_links();
        rev_sorted.sort_unstable_by_key(|(_, link)| link.map(|link| cmp::Reverse(link.to.round)));

        let mut target_deps = FuturesUnordered::new();
        let Some(mut last_scanned_round) = r_0.upgrade() else {
            return Ok(None); // no new data
        };
        for (role, maybe_link) in rev_sorted {
            let Some(link) = maybe_link else {
                continue;
            };
            if last_scanned_round.round() != link.to.round {
                match last_scanned_round.scan(link.to.round) {
                    None => break,
                    Some(dag_round) => last_scanned_round = dag_round,
                }
            }
            let (fut, _) = last_scanned_round.add_dependency(
                &link.to.author,
                &link.to.digest,
                info.author(),
                downloader,
                store,
                ctx,
            );
            target_deps
                .push(fut.map(move |res| res.map(|opt| opt.map(|dp| (dp, role, &link.through)))));
        }
        drop(last_scanned_round);

        let prev_round = info.round().prev();
        let max_allowed_dep_time =
            info.time() + UnixTime::from_millis(ctx.conf().consensus.clock_skew_millis.get() as _);
        let mut invalid_reason = None;

        while let Some(task_result) = target_deps.next().await {
            let Some((dag_point, role, through)) = task_result? else {
                continue; // one old link doesn't mean others are unreachable
            };
            let dep_id = *dag_point.id();

            let dep = match Self::dependency(
                latest_invalid_dep,
                &dag_point,
                Some(through),
                prev_round,
                ctx.conf(),
            ) {
                Ok(dep) => dep,
                Err(reason) => {
                    invalid_reason = Some(reason);
                    continue; // invalidating deps (ill and not found) are not checked against
                }
            };

            if dep.time() > max_allowed_dep_time {
                // dependency time may exceed those in point only by a small value from config
                invalid_reason = Some(InvalidReason::DependencyTimeTooFarInFuture(dep_id));
            }

            if !dep.is_anchor_stage(role) {
                invalid_reason = Some(InvalidReason::AnchorLinkRole((role, dep_id)));
                continue;
            }
            match role {
                AnchorStageRole::Proof => {
                    if !info.is_anchor_proof() && dep.anchor_time() != info.anchor_time() {
                        // exclusion: anchor proof inherits time from candidate (its prev point)
                        invalid_reason =
                            Some(InvalidReason::AnchorTimeNotInheritedFromProof(dep_id));
                    }
                }
                AnchorStageRole::Trigger => {
                    if let Some(reason) = Self::check_trigger_proof(info, dep, true) {
                        invalid_reason = Some(reason);
                    }
                }
            }
        }

        Ok(invalid_reason)
    }

    fn check_trigger_proof(
        info: &PointInfo,
        trigger_path: &PointInfo,
        is_target: bool, // false for link source
    ) -> Option<InvalidReason> {
        let proof = info.anchor_proof().target();
        let bound = trigger_path.anchor_proof().top();

        (proof.round() <= bound.round() && proof.id() != bound.id())
            .then(|| InvalidReason::TriggerProofMismatch((*trigger_path.id(), is_target)))
    }

    /// an equivalent to [`DagPoint::trusted`] that also breaks a chain of trans invalid points
    fn dependency<'a>(
        inv_dep: &mut Option<InvalidDependency>,
        dag_point: &'a DagPoint,
        indirect_through: Option<&Through>,
        prev_round: Round,
        conf: &MempoolConfig,
    ) -> Result<&'a PointInfo, InvalidReason> {
        let (inv_info, root_cause_id, reason) = match dag_point {
            DagPoint::Valid(valid) => return Ok(valid.info()),
            DagPoint::Invalid(invalid) if invalid.is_certified() => return Ok(invalid.info()),
            DagPoint::TransInvalid(invalid) if invalid.is_certified() => return Ok(invalid.info()),
            DagPoint::Invalid(invalid) => (invalid.info(), invalid.info().id(), invalid.reason()),
            DagPoint::TransInvalid(invalid) => {
                // for example, with config value 20 and oldest invalid point at round 0,
                // points at rounds 1..=20 will be transitionally invalidated
                // and point at round 21 will become valid again
                let root = invalid.root_cause();
                let last_invalid = root.link.to.round + conf.consensus.commit_history_rounds.get();
                if prev_round >= last_invalid {
                    return Ok(invalid.info());
                }
                (invalid.info(), &root.link.to, &root.reason)
            }
            DagPoint::IllFormed(ill) => {
                let tuple = (*ill.id(), ill.reason().clone());
                return Err(InvalidReason::DepIllFormed(tuple));
            }
            DagPoint::NotFound(not_found) => {
                return Err(InvalidReason::DepNotFound(*not_found.id()));
            }
        };

        // newer round takes priority; at equal rounds `has_dag_round` takes priority;
        // no order within (round, has_dag_round) group: let every cause a chance to be propagated
        if (inv_dep.as_ref()).is_none_or(|old| {
            old.link.to.round < root_cause_id.round
                || (old.link.to.round == root_cause_id.round
                    && !old.reason.has_dag_round()
                    && reason.has_dag_round())
        }) {
            *inv_dep = Some(InvalidDependency {
                reason: reason.clone(),
                link: IndirectLink {
                    to: *root_cause_id,
                    through: indirect_through.cloned().unwrap_or_else(|| {
                        if dag_point.round() == prev_round {
                            Through::Includes(*dag_point.author())
                        } else {
                            Through::Witness(*dag_point.author())
                        }
                    }),
                },
            });
        };

        // an (in)direct invalid dependency has to be checked against, but not invalidating one
        Ok(inv_info)
    }

    /// blame author and every dependent point's author
    fn is_proof_ok(
        info: &PointInfo,   // @ r+0
        proven: &PointInfo, // @ r-1
        require_regular_points: RequireRegularPoints,
    ) -> Option<InvalidReason> {
        assert_eq!(
            info.author(),
            proven.author(),
            "Coding error: mismatched authors of proof and its vertex"
        );
        assert_eq!(
            info.round().prev(),
            proven.round(),
            "Coding error: mismatched rounds of proof and its vertex"
        );
        let prev_digest = info
            .prev_digest()
            .expect("Coding error: passed point doesn't contain proof for a given vertex");
        assert_eq!(
            prev_digest,
            proven.digest(),
            "Coding error: mismatched previous point of the same author, must have been checked before"
        );
        if !require_regular_points.0 && proven.is_anchor_proof() {
            if !info.is_anchor_trigger() {
                return Some(InvalidReason::NotTrigger(*proven.id()));
            }
            let is_terminal_trigger = !info.is_anchor_proof();
            if is_terminal_trigger && let Some((_, false)) = proven.sticky_anchors() {
                return Some(InvalidReason::TerminalTriggerBeforeLastProof(*proven.id()));
            }
        }

        if info.time() <= proven.time() {
            // time must be increasing by the same author until it stops referencing previous points
            return Some(InvalidReason::TimeNotGreaterThanInPrevPoint(*proven.id()));
        }
        if info.is_anchor_proof() && info.anchor_time() != proven.time() {
            // anchor proof must inherit its candidate's time
            return Some(InvalidReason::AnchorProofDoesntInheritAnchorTime(
                *proven.id(),
            ));
        }
        None
    }
}

/// [`Self::verify`] the first and mandatory check of any Point received no matter where from
#[must_use = "call BasicVerifier::verify() to get result"]
pub struct BasicVerifier<'a>(Result<BasicVerifierInner<'a>, VerifyError>);
impl<'a> BasicVerifier<'a> {
    pub fn new(
        info: &'a PointInfo,
        peer_schedule_stateless: &PeerScheduleStateless,
        conf: &'a MempoolConfig,
    ) -> Self {
        Self(BasicVerifierInner::new(info, peer_schedule_stateless, conf))
    }

    pub fn verify(self) -> Result<(), VerifyError> {
        let result = (self.0).and_then(|inner| {
            (inner.check_well_formed())
                .and_then(BasicVerifierInner::check_peers)
                .map_err(VerifyError::IllFormed)
        });
        ValidateCtx::verified(&result);
        result
    }
}

struct BasicVerifierInner<'a> {
    info: &'a PointInfo,                                          // @ r+0
    same_round_peers: (PeerCount, Arc<FastHashSet<PeerId>>),      // @ r+0
    includes_peers: (PeerCount, Arc<FastHashSet<PeerId>>),        // @ r-1
    witness_peers: Option<(PeerCount, Arc<FastHashSet<PeerId>>)>, // @ r-2
    conf: &'a MempoolConfig,
}

impl<'a> BasicVerifierInner<'a> {
    fn new(
        info: &'a PointInfo, // @ r+0
        peer_schedule_stateless: &PeerScheduleStateless,
        conf: &'a MempoolConfig,
    ) -> Result<Self, VerifyError> {
        fn peer_count_genesis(
            len: usize,
            round: Round,
            point_map: PointMap,
        ) -> Result<PeerCount, VerifyError> {
            if len == PeerCount::GENESIS.full() {
                Ok(PeerCount::GENESIS)
            } else {
                Err(VerifyError::Fail(UninitVset((len, round, point_map))))
            }
        }

        fn peer_count(
            len: usize,
            round: Round,
            point_map: PointMap,
        ) -> Result<PeerCount, VerifyError> {
            PeerCount::try_from(len)
                .map_err(|_e| VerifyError::Fail(UninitVset((len, round, point_map))))
        }

        let rounds_to_genesis = (info.round() - conf.genesis_round.prev().0).0;

        let a = peer_schedule_stateless.peers_for(info.round()).clone();
        let peer_count_a = if rounds_to_genesis == 0 {
            return Err(VerifyError::IllFormed(IllFormedReason::BeforeGenesis));
        } else if rounds_to_genesis == 1 {
            peer_count_genesis(a.len(), info.round(), PointMap::Evidence)?
        } else {
            peer_count(a.len(), info.round(), PointMap::Evidence)?
        };

        if !a.contains(info.author()) {
            return Err(VerifyError::IllFormed(IllFormedReason::UnknownAuthor));
        }

        let this = match rounds_to_genesis {
            0 => unreachable!(),
            1 => Self {
                info,
                same_round_peers: (peer_count_a, a.clone()),
                includes_peers: (peer_count_a, a),
                witness_peers: None,
                conf,
            },
            2 => {
                let b_round = info.round().prev();
                let b = peer_schedule_stateless.peers_for(b_round).clone();
                let peer_count_b = peer_count_genesis(b.len(), b_round, PointMap::Includes)?;
                Self {
                    info,
                    same_round_peers: (peer_count_a, a),
                    includes_peers: (peer_count_b, b),
                    witness_peers: None,
                    conf,
                }
            }
            more => {
                let bc_rounds = [info.round().prev(), info.round().prev().prev()];
                let [b, c] = peer_schedule_stateless.peers_for_array(bc_rounds);
                let peer_count_b = peer_count(b.len(), bc_rounds[0], PointMap::Includes)?;
                let peer_count_c = if more == 3 {
                    peer_count_genesis(c.len(), bc_rounds[1], PointMap::Witness)?
                } else {
                    peer_count(c.len(), bc_rounds[1], PointMap::Witness)?
                };
                Self {
                    info,
                    same_round_peers: (peer_count_a, a),
                    includes_peers: (peer_count_b, b),
                    witness_peers: Some((peer_count_c, c)),
                    conf,
                }
            }
        };

        // short checks to not clone the arcs

        for (role, link) in info.indirect_anchor_links() {
            if let Some(link) = link
                && !(peer_schedule_stateless.peers_for(link.to.round)).contains(&link.to.author)
            {
                let reason = IllFormedReason::UnknownPeerInAnchorLink(role);
                return Err(VerifyError::IllFormed(reason));
            }
        }

        Ok(this)
    }

    /// allows to link this [`PointInfo`] with its dependencies for validation and commit;
    /// its decided later in [`Self::check_proof_link`] whether current point belongs to leader
    fn check_well_formed(self) -> Result<Self, IllFormedReason> {
        if self.info.round() == self.conf.genesis_round {
            if *self.info.digest() != self.conf.genesis_digest {
                return Err(IllFormedReason::FalseGenesis);
            }
            if self.info.payload_len() > 0 {
                return Err(IllFormedReason::TooLargePayload(self.info.payload_bytes()));
            }
            // calling method checks maps to throw `MustBeEmpty` and also checks author
            return (self.info.check_structure(true))
                .map_or_else(|e| Err(IllFormedReason::Structure(e)), |()| Ok(self));
        }

        if self.info.payload_bytes() > self.conf.consensus.payload_batch_bytes.get() {
            return Err(IllFormedReason::TooLargePayload(self.info.payload_bytes()));
        }

        (self.info.check_structure(false)).map_err(IllFormedReason::Structure)?;

        if let Some((sticky_anchors, is_last)) = self.info.sticky_anchors() {
            if sticky_anchors > self.conf.consensus.sticky_anchors {
                return Err(IllFormedReason::TooManyStickyAnchors(sticky_anchors));
            } else if is_last != (sticky_anchors == self.conf.consensus.sticky_anchors) {
                return Err(IllFormedReason::BadLastStickyFlag);
            }
        }

        if (AnchorStageRole::ALL.into_iter())
            .any(|role| self.info.anchor(role).target().round() < self.conf.genesis_round)
        {
            return Err(IllFormedReason::LinksAcrossGenesis);
        }

        Ok(self)
    }

    /// blame author and every dependent point's author
    fn check_peers(self) -> Result<(), IllFormedReason> {
        // Every point producer @ r-1 must prove its delivery to 2/3 signers @ r+0
        // inside proving point @ r+0.
        {
            let (total, scheduled) = &self.same_round_peers;
            let evidence = &self.info.evidence();
            if !evidence.is_empty() {
                if *total == PeerCount::GENESIS {
                    return Err(IllFormedReason::MustBeEmpty(PointMap::Evidence));
                }
                let unknown = evidence
                    .keys()
                    .filter(|id| !scheduled.contains(id))
                    .copied()
                    .collect::<Vec<_>>();
                if !unknown.is_empty() {
                    return Err(IllFormedReason::UnknownPeers((unknown, PointMap::Evidence)));
                }
                let len = evidence.len();
                if len < total.majority_of_others() {
                    let reason = IllFormedReason::LackOfPeers((len, *total, PointMap::Evidence));
                    return Err(reason);
                }
            }
        }

        {
            let (total, scheduled) = &self.includes_peers;
            let includes = &self.info.includes();
            let unknown = includes
                .keys()
                .filter(|id| !scheduled.contains(id))
                .copied()
                .collect::<Vec<_>>();
            if !unknown.is_empty() {
                return Err(IllFormedReason::UnknownPeers((unknown, PointMap::Includes)));
            }
            let len = includes.len();
            if len < total.majority() {
                let reason = IllFormedReason::LackOfPeers((len, *total, PointMap::Includes));
                return Err(reason);
            }
        }

        match &self.witness_peers {
            None => {
                if !self.info.witness().is_empty() {
                    return Err(IllFormedReason::MustBeEmpty(PointMap::Witness));
                }
            }
            Some((_, scheduled)) => {
                if !self.info.witness().is_empty() {
                    let peers = self.info.witness().keys();
                    let unknown = peers
                        .filter(|peer| !scheduled.contains(peer))
                        .copied()
                        .collect::<Vec<_>>();
                    if !unknown.is_empty() {
                        return Err(IllFormedReason::UnknownPeers((unknown, PointMap::Witness)));
                    }
                }
            }
        }

        Ok(())
    }
}

/// Order in which a point was resolved at its DAG location
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedOrd {
    /// The first one, before the location was closed for signing
    First,
    /// Another version of the point was resolved earlier
    Alt,
    /// The first valid one, but the location was already closed for signing
    Late,
}

impl ValidateCtx {
    const KIND: &'static str = "kind";

    fn verified(result: &Result<(), VerifyError>) {
        let label = match result {
            Err(VerifyError::Fail(UninitVset(_))) => "uninit_vset",
            Err(VerifyError::IllFormed(IllFormedReason::UnknownPeers(_))) => "bad_peer",
            Err(VerifyError::IllFormed(_)) => "ill_formed",
            Ok(_) => {
                metrics::counter!("tycho_mempool_points_verify_ok").increment(1);
                return;
            }
        };
        metrics::counter!("tycho_mempool_points_verify_err", Self::KIND => label).increment(1);
    }

    pub fn resolved(dag_point: &DagPoint, ord: ResolvedOrd) {
        const ORD: &str = "ord";
        let ord = match ord {
            ResolvedOrd::First => "first",
            ResolvedOrd::Alt => "alt",
            ResolvedOrd::Late => "late",
        };
        let kind = match dag_point {
            DagPoint::NotFound(_) => "not_found",
            DagPoint::IllFormed(_) => "ill_formed",
            DagPoint::Invalid(_) => "invalid",
            DagPoint::TransInvalid(_) => "trans_invalid",
            DagPoint::Valid(_) => {
                metrics::counter!("tycho_mempool_points_resolved_ok", ORD => ord).increment(1);
                return;
            }
        };
        metrics::counter!("tycho_mempool_points_resolved_err", ORD => ord, Self::KIND => kind)
            .increment(1);
    }

    fn validated(&self, cert: &Cert, result: ValidateResult) -> TaskResult<ValidateResult> {
        match &result {
            ValidateResult::IllFormed(reason) => {
                tracing::error!(
                    parent: self.span(),
                    result = "ill-formed",
                    is_certified = cert.is_certified(),
                    reason = display(reason),
                    "validated",
                );
            }
            ValidateResult::Invalid(reason) => {
                tracing::warn!(
                    parent: self.span(),
                    is_certified = cert.is_certified(),
                    result = "invalid",
                    reason = display(reason),
                    "validated",
                );
            }
            ValidateResult::TransInvalid(reason) => {
                tracing::warn!(
                    parent: self.span(),
                    is_certified = cert.is_certified(),
                    result = "trans invalid",
                    reason = debug(reason),
                    "validated",
                );
            }
            ValidateResult::Valid => {
                tracing::debug!(
                    parent: self.span(),
                    is_certified = cert.is_certified(),
                    result = "valid",
                    "validated",
                );
            }
        };
        Ok(result)
    }
}
