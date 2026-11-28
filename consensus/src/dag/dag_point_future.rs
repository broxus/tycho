use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::Poll;

use futures_util::future::{BoxFuture, Either};
use futures_util::{FutureExt, future};
use tokio::sync::{mpsc, oneshot};
use tycho_crypto::ed25519::KeyPair;
use tycho_network::PeerId;
use tycho_util::futures::{Shared, WeakShared};
use tycho_util::sync::OnceTake;

use self::local_rollback::LocalPointWrite;
use crate::dag::dag_location::InclusionState;
use crate::dag::{
    BasicVerifier, DagRound, IllFormedReason, InvalidDependency, InvalidReason, UninitVset,
    ValidateResult, Verifier, VerifyError,
};
use crate::effects::{
    AltFormat, Cancelled, Ctx, DownloadCtx, RoundCtx, SpawnLimit, Task, TaskResult, ValidateCtx,
};
use crate::engine::NodeConfig;
use crate::intercom::{DownloadResult, Downloader};
use crate::models::point_status::*;
use crate::models::{
    Cert, CertDirectDeps, DagPoint, Digest, Point, PointId, PointInfo, PointRestore, WeakCert,
};
use crate::storage::MempoolStore;

static LIMIT: LazyLock<SpawnLimit> =
    LazyLock::new(|| SpawnLimit::new(NodeConfig::get().max_blocking_tasks.get() as usize));

#[derive(Clone)]
pub struct DagPointFuture(DagPointFutureType);

impl future::Future for DagPointFuture {
    type Output = TaskResult<DagPoint>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        match &mut self.0 {
            DagPointFutureType::Validate { task, .. }
            | DagPointFutureType::Download { task, .. } => match task.poll_unpin(cx) {
                Poll::Ready((result, _)) => Poll::Ready(result),
                Poll::Pending => Poll::Pending,
            },
            DagPointFutureType::Restore { lazy, .. } => match lazy.poll_unpin(cx) {
                Poll::Ready((result, _)) => Poll::Ready(result),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

#[derive(Clone)]
enum DagPointFutureType {
    Validate {
        task: Shared<Task<DagPoint>>,
        // normally, if we are among the last nodes to validate some broadcast point,
        // we can receive its proof from author, check its signatures and skip validation of the vertex and its deps
        cert: Cert,
    },
    Download {
        task: Shared<Task<DagPoint>>,
        // this could be a `Notify`, but both sender and receiver must be used only once
        cert: Cert,
        dependers_tx: mpsc::UnboundedSender<PeerId>,
        resolve: Arc<OnceTake<oneshot::Sender<DownloadResult>>>,
    },
    Restore {
        lazy: Shared<BoxFuture<'static, TaskResult<DagPoint>>>,
        cert: Cert,
    },
}

impl DagPointFuture {
    /// locally created points are assumed to be valid, checked prior insertion if needed;
    /// for points of others - there are all other methods
    #[allow(clippy::too_many_arguments)] // TODO arch: make args less granular
    pub fn new_local_valid(
        point_dag_round: &DagRound,
        point: &Point,
        key_pair: Option<Arc<KeyPair>>,
        state: &InclusionState,
        triggers_tx: &mpsc::UnboundedSender<WeakDagPointFuture>,
        downloader: Downloader,
        store: MempoolStore,
        round_ctx: &RoundCtx,
    ) -> Self {
        let point_dag_round = point_dag_round.downgrade();
        let info = point.info().clone();
        let point = point.clone();
        let state = state.clone();
        let triggers_tx = triggers_tx.clone();
        let validate_ctx = ValidateCtx::new(round_ctx, &info);
        let cert = Cert::default();
        let cert_clone = cert.clone();

        let (self_weak_tx, self_weak_rx) = oneshot::channel();

        let task = round_ctx.task().spawn(async move {
            let bv = BasicVerifier::new(
                &info,
                &downloader.peer_schedule().atomic(),
                validate_ctx.conf(),
            );
            if let Err(error) = bv.verify() {
                let _span = validate_ctx.span().enter();
                panic!("Failed to verify own point: {error}, {info:?}")
            }

            // out of hot path: assume `Broadcaster` is good in rejection of bad signatures
            // and `Producer` puts signatures for the right `prev_digest` into the point
            let check_evidence_fn = {
                let info = info.clone();
                move || info.check_evidence()
            };
            let check_evidence_task = validate_ctx.task().spawn_blocking(check_evidence_fn);

            let db_write = Arc::new(LocalPointWrite::new(point, store.clone()));
            let abort_guard = scopeguard::guard(db_write.clone(), |write| {
                // run db task in current async thread: otherwise it may not start (abort on drop)
                // or survive Engine restart and interfere with load of the last broadcast point
                write.cancel_and_rollback();
            });

            // write as a happy path, rollback after validation if not ok
            let store_fn = {
                let write = db_write.clone();
                let mut status = Self::new_valid_status(&info, &cert);
                status.is_first_valid = true;
                status.is_first_resolved = true;
                move || write.insert(&PointStatusStored::Valid(status))
            };
            let store_task = validate_ctx.task().spawn_blocking(store_fn);

            // all dependencies are resolved so expect the validation to finish earlier than store
            let validated = Verifier::validate(
                info.clone(),
                point_dag_round,
                downloader,
                store.clone(),
                cert.clone(),
                validate_ctx.clone(),
            )
            .await?;

            let validate_local_point = || {
                use anyhow::bail;
                match &validated {
                    ValidateResult::Valid => {}
                    ValidateResult::TransInvalid(reason) => bail!("trans Invalid: {reason:?}"),
                    ValidateResult::Invalid(reason) => bail!("Invalid: {reason}"),
                    ValidateResult::IllFormed(reason) => bail!("Ill-formed: {reason}"),
                }
                let (dag_point, status) =
                    Self::acquire_validated(&state, info.clone(), cert, validated);

                match &status {
                    PointStatusStored::Valid(status) if status.is_first_valid => {}
                    _ => bail!("must be first valid, got {status}"),
                }

                // nobody knows our point yet, so we can resolve state before store is joined;
                // this publication relies deliberately on no internal and external observers
                state.resolve(&dag_point);

                // requires to be both first resolved and first valid
                let signed =
                    state.sign(dag_point.round(), key_pair.as_deref(), validate_ctx.conf());
                if !signed.as_ref().is_some_and(|sig| sig.is_ok()) {
                    bail!(
                        "cannot be signed (coding or config error); got {:?}",
                        signed.as_ref().map(|r| r.as_ref().map(|s| s.alt()))
                    );
                }
                Ok(dag_point)
            };

            let local_point_validated = validate_ctx.span().in_scope(validate_local_point);

            let (sig_check, ()) = futures_util::try_join!(check_evidence_task, store_task)?;

            let local_point_validated = match sig_check {
                Ok(()) => match local_point_validated {
                    Ok(dag_point) => Ok(dag_point),
                    Err(err) => {
                        let status = PointStatusStored::Invalid(PointStatusInvalid {
                            is_first_resolved: false,
                            has_proof: false,
                            has_dag_round: true,
                        });
                        Err((err.to_string(), status))
                    }
                },
                Err(sig_err) => {
                    let status = PointStatusStored::IllFormed(PointStatusIllFormed {
                        is_first_resolved: false,
                        has_proof: false,
                        is_reason_final: true,
                    });
                    Err((sig_err.to_string(), status))
                }
            };

            let dag_point = match local_point_validated {
                Ok(dag_point) => dag_point,
                Err((err, status)) => {
                    let fut = validate_ctx.task().spawn_blocking({
                        let write = db_write.clone();
                        move || write.rollback_with_status(&status)
                    });
                    fut.await?;
                    scopeguard::ScopeGuard::into_inner(abort_guard);
                    let _span = validate_ctx.span().enter();
                    panic!("local point {err}; {info:?}");
                }
            };

            scopeguard::ScopeGuard::into_inner(abort_guard);

            Self::ok(self_weak_rx, &triggers_tx, dag_point).await
        });

        Self::finish(self_weak_tx, DagPointFutureType::Validate {
            task: Shared::new(task),
            cert: cert_clone,
        })
    }

    pub fn new_ill_formed_broadcast(
        point: &Point,
        reason: &IllFormedReason,
        state: &InclusionState,
        triggers_tx: &mpsc::UnboundedSender<WeakDagPointFuture>,
        store: &MempoolStore,
        round_ctx: &RoundCtx,
    ) -> Self {
        let point = point.clone();
        let reason = reason.clone();
        let state = state.clone();
        let triggers_tx = triggers_tx.clone();
        let store = store.clone();
        let task_ctx = round_ctx.task();
        let round_ctx = round_ctx.clone();
        let cert = Cert::default();
        let cert_clone = cert.clone();

        let (self_weak_tx, self_weak_rx) = oneshot::channel();

        let task = task_ctx.spawn(async move {
            let ctx = round_ctx.clone();
            let full_fn = move || {
                let _span = round_ctx.span().enter();
                let id = point.info().id();

                let mut status = PointStatusIllFormed {
                    is_first_resolved: false,
                    has_proof: false,
                    is_reason_final: reason.is_final(),
                };
                state.acquire(id, &mut status); // only after persisted

                let dag_point = DagPoint::new_ill_formed(*id, cert, &status, reason);
                store.insert_point(&point, &PointStatusStored::IllFormed(status));

                state.resolve(&dag_point);
                dag_point
            };
            let dag_point = LIMIT.spawn_blocking(ctx.task(), full_fn).await.await?;
            Self::ok(self_weak_rx, &triggers_tx, dag_point).await
        });

        Self::finish(self_weak_tx, DagPointFutureType::Validate {
            task: Shared::new(task),
            cert: cert_clone,
        })
    }

    #[allow(clippy::too_many_arguments)] // TODO arch: make args less granular
    pub fn new_broadcast(
        point_dag_round: &DagRound,
        point: &Point,
        state: &InclusionState,
        triggers_tx: &mpsc::UnboundedSender<WeakDagPointFuture>,
        downloader: &Downloader,
        store: &MempoolStore,
        round_ctx: &RoundCtx,
    ) -> Self {
        let point_dag_round = point_dag_round.downgrade();
        let info = point.info().clone();
        let point = point.clone();
        let state = state.clone();
        let triggers_tx = triggers_tx.clone();
        let downloader = downloader.clone();
        let store = store.clone();
        let validate_ctx = ValidateCtx::new(round_ctx, &info);
        let cert = Cert::default();
        let cert_clone = cert.clone();

        let (self_weak_tx, self_weak_rx) = oneshot::channel();

        let task = round_ctx.task().spawn(async move {
            let store_fn = {
                let store = store.clone();
                let status = PointStatusStored::Found(Default::default());
                move || store.insert_point(&point, &status)
            };
            let store_task = LIMIT.spawn_blocking(validate_ctx.task(), store_fn).await;

            let validated = Verifier::validate(
                info.clone(),
                point_dag_round,
                downloader,
                store.clone(),
                cert.clone(),
                validate_ctx.clone(),
            )
            .await?;

            store_task.await?;

            let (dag_point, status) = (validate_ctx.span())
                .in_scope(|| Self::acquire_validated(&state, info, cert, validated));

            let store_fn = move || {
                store.set_status(&dag_point.key(), &status, dag_point.prev_digest());
                state.resolve(&dag_point);
                dag_point
            };
            let nested = LIMIT.spawn_blocking(validate_ctx.task(), store_fn);
            Self::ok(self_weak_rx, &triggers_tx, nested.await.await?).await
        });

        Self::finish(self_weak_tx, DagPointFutureType::Validate {
            task: Shared::new(task),
            cert: cert_clone,
        })
    }

    #[allow(clippy::too_many_arguments)] // TODO arch: make args less granular
    pub fn new_download<T>(
        point_dag_round: &DagRound,
        author: &PeerId,
        digest: &Digest,
        first_depender: Option<&PeerId>,
        state: &InclusionState,
        triggers_tx: &mpsc::UnboundedSender<WeakDagPointFuture>,
        downloader: &Downloader,
        store: &MempoolStore,
        into_round_ctx: &T,
    ) -> Self
    where
        T: Ctx + Clone + Send + 'static,
        for<'a> &'a T: Into<RoundCtx>,
    {
        let point_id = PointId {
            author: *author,
            round: point_dag_round.round(),
            digest: *digest,
        };
        let point_dag_round = point_dag_round.downgrade();
        let state = state.clone();
        let triggers_tx = triggers_tx.clone();
        let downloader = downloader.clone();
        let store = store.clone();
        let task_ctx = into_round_ctx.task();
        let into_round_ctx = into_round_ctx.clone();

        let (dependers_tx, dependers_rx) = mpsc::unbounded_channel();
        _ = dependers_tx.send(*author);
        let first_depender = first_depender.copied();
        if let Some(depender) = first_depender {
            _ = dependers_tx.send(depender);
        }
        let (broadcast_tx, broadcast_rx) = oneshot::channel();
        let cert = Cert::default();
        let cert_clone = cert.clone();

        let (self_weak_tx, self_weak_rx) = oneshot::channel();

        let task = task_ctx.spawn(async move {
            let download_ctx = DownloadCtx::new(&into_round_ctx, &point_id);
            let store = store.clone();
            let downloaded = downloader
                .run(
                    &point_id,
                    first_depender,
                    dependers_rx,
                    broadcast_rx,
                    download_ctx,
                )
                .await?;
            match downloaded {
                DownloadResult::Verified(point) => {
                    let info = point.info().clone();

                    let store_fn = {
                        let store = store.clone();
                        let status = PointStatusStored::Found(Default::default());
                        move || store.insert_point(&point, &status)
                    };
                    let store_task = LIMIT.spawn_blocking(into_round_ctx.task(), store_fn).await;

                    let validate_ctx = ValidateCtx::new(&into_round_ctx, &info);
                    let validated = Verifier::validate(
                        info.clone(),
                        point_dag_round,
                        downloader,
                        store.clone(),
                        cert.clone(),
                        validate_ctx,
                    )
                    .await?;

                    store_task.await?;

                    let ctx = into_round_ctx.clone();

                    let (dag_point, status) = (ctx.span())
                        .in_scope(|| Self::acquire_validated(&state, info, cert, validated));

                    let store_fn = move || {
                        let _guard = ctx.span().enter();
                        store.set_status(&dag_point.key(), &status, dag_point.prev_digest());
                        state.resolve(&dag_point);
                        dag_point
                    };
                    let nested = LIMIT.spawn_blocking(into_round_ctx.task(), store_fn);
                    Self::ok(self_weak_rx, &triggers_tx, nested.await.await?).await
                }
                DownloadResult::IllFormed(point, VerifyError::IllFormed(reason)) => {
                    let mut status = PointStatusIllFormed {
                        is_first_resolved: false,
                        has_proof: cert.has_proof(),
                        is_reason_final: reason.is_final(),
                    };
                    state.acquire(&point_id, &mut status);
                    let dag_point = DagPoint::new_ill_formed(point_id, cert, &status, reason);
                    let ctx = into_round_ctx.clone();

                    let store_fn = move || {
                        let _guard = ctx.span().enter();
                        store.insert_point(&point, &PointStatusStored::IllFormed(status));
                        state.resolve(&dag_point);
                        dag_point
                    };
                    let nested = LIMIT.spawn_blocking(into_round_ctx.task(), store_fn);
                    Self::ok(self_weak_rx, &triggers_tx, nested.await.await?).await
                }
                DownloadResult::IllFormed(point, VerifyError::Fail(UninitVset(_))) => {
                    let store_status = PointStatusFound {
                        has_proof: cert.has_proof(),
                    };
                    let mut status = PointStatusNotFound {
                        is_first_resolved: false,
                        has_proof: false,
                        author: point_id.author,
                    };
                    state.acquire(&point_id, &mut status);
                    // to raise HistoryConflict and restart mempool at next block
                    let dag_point = DagPoint::new_not_found(point_id, cert, &status);
                    let ctx = into_round_ctx.clone();

                    let store_fn = move || {
                        let _guard = ctx.span().enter();
                        // to retry `verify()` at restart with new TKA and maybe also vset
                        store.insert_point(&point, &PointStatusStored::Found(store_status));
                        state.resolve(&dag_point);
                        dag_point
                    };
                    let nested = LIMIT.spawn_blocking(into_round_ctx.task(), store_fn);
                    Self::ok(self_weak_rx, &triggers_tx, nested.await.await?).await
                }
                DownloadResult::NotFound => {
                    let mut status = PointStatusNotFound {
                        is_first_resolved: false,
                        has_proof: false,
                        author: point_id.author,
                    };
                    state.acquire(&point_id, &mut status);
                    let dag_point = DagPoint::new_not_found(point_id, cert, &status);
                    let ctx = into_round_ctx.clone();

                    let store_fn = move || {
                        let _guard = ctx.span().enter();
                        let status = PointStatusStored::NotFound(status);
                        store.set_status(&point_id.key(), &status, dag_point.prev_digest());
                        state.resolve(&dag_point);
                        dag_point
                    };
                    let nested = LIMIT.spawn_blocking(into_round_ctx.task(), store_fn);
                    Self::ok(self_weak_rx, &triggers_tx, nested.await.await?).await
                }
            }
        });

        Self::finish(self_weak_tx, DagPointFutureType::Download {
            task: Shared::new(task),
            cert: cert_clone,
            dependers_tx,
            resolve: Arc::new(OnceTake::new(broadcast_tx)),
        })
    }

    #[allow(clippy::too_many_arguments)] // TODO arch: make args less granular
    pub fn new_restore(
        point_dag_round: &DagRound,
        point_restore: PointRestore,
        state: &InclusionState,
        triggers_tx: &mpsc::UnboundedSender<WeakDagPointFuture>,
        downloader: &Downloader,
        store: &MempoolStore,
        round_ctx: &RoundCtx,
    ) -> Self {
        let cert = Cert::default();
        let cert_clone = cert.clone();

        if let Some(info) = match &point_restore {
            PointRestore::Valid(info, _)
            | PointRestore::TransInvalid(info, _)
            | PointRestore::Invalid(info, _) => Some(info),
            // deps for `Found` are set in `validate()`
            PointRestore::IllFormed(_, _)
            | PointRestore::NotFound(_, _)
            | PointRestore::Found(_, _) => None,
        } {
            cert.set_deps(Self::gather_cert_deps(point_dag_round, info));
        }
        if point_restore.has_proof() {
            cert.certify(round_ctx.conf());
        }

        // ignore committed status flag to repeat commit after reboot

        // keep this section sync so that call site may not wait for each result to resolve
        let validate_or_restore = match point_restore {
            PointRestore::Valid(info, mut status) => {
                state.acquire_restore(info.id(), &mut status);
                let dag_point = DagPoint::new_valid(info, cert, &status);
                Either::Right(dag_point)
            }
            PointRestore::TransInvalid(info, mut status) => {
                let root_cause = InvalidDependency {
                    link: status.root_cause.clone(),
                    reason: InvalidReason::AfterLoadFromDb {
                        has_dag_round: status.has_dag_round,
                    },
                };
                state.acquire_restore(info.id(), &mut status);
                let dag_point = DagPoint::new_trans_invalid(info, cert, &status, root_cause);
                Either::Right(dag_point)
            }
            PointRestore::Invalid(info, mut status) => {
                let reason = InvalidReason::AfterLoadFromDb {
                    has_dag_round: status.has_dag_round,
                };
                state.acquire_restore(info.id(), &mut status);
                let dag_point = DagPoint::new_invalid(info, cert, &status, reason);
                Either::Right(dag_point)
            }
            PointRestore::IllFormed(id, mut status) => {
                let reason = IllFormedReason::AfterLoadFromDb {
                    is_final: status.is_reason_final,
                };
                state.acquire_restore(&id, &mut status);
                let dag_point = DagPoint::new_ill_formed(id, cert, &status, reason);
                Either::Right(dag_point)
            }
            PointRestore::NotFound(key, mut status) => {
                let id = PointId {
                    author: status.author,
                    round: key.round,
                    digest: key.digest,
                };
                state.acquire_restore(&id, &mut status);
                let dag_point = DagPoint::new_not_found(id, cert, &status);
                Either::Right(dag_point)
            }
            PointRestore::Found(info, _) => Either::Left(info),
        };

        match validate_or_restore {
            Either::Left(verified) => {
                let point_dag_round = point_dag_round.downgrade();
                let state = state.clone();
                let triggers_tx = triggers_tx.clone();
                let downloader = downloader.clone();
                let store = store.clone();
                let round_ctx = round_ctx.clone();
                let ctx = round_ctx.clone();
                let cert = cert_clone.clone();

                let (self_weak_tx, self_weak_rx) = oneshot::channel();

                let future = async move {
                    let validate_ctx = ValidateCtx::new(&round_ctx, &verified);
                    let validated = Verifier::validate(
                        verified.clone(),
                        point_dag_round,
                        downloader,
                        store.clone(),
                        cert.clone(),
                        validate_ctx,
                    )
                    .await?;

                    let (dag_point, status) = (round_ctx.span())
                        .in_scope(|| Self::acquire_validated(&state, verified, cert, validated));
                    let ctx = round_ctx.clone();

                    let store_fn = move || {
                        let _guard = ctx.span().enter();
                        store.set_status(&dag_point.key(), &status, dag_point.prev_digest());
                        state.resolve(&dag_point);
                        dag_point
                    };
                    let nested = LIMIT.spawn_blocking(round_ctx.task(), store_fn);
                    Self::ok(self_weak_rx, &triggers_tx, nested.await.await?).await
                };
                let lazy = Box::pin(async move { ctx.task().spawn(future).await });
                Self::finish(self_weak_tx, DagPointFutureType::Restore {
                    lazy: Shared::new(lazy),
                    cert: cert_clone,
                })
            }
            Either::Right(dag_point) => {
                state.resolve(&dag_point);
                let is_ok_to_send = super::commit::filter(&dag_point).is_some();
                let ready = Box::pin(future::ready(Ok(dag_point)));
                let this = Self(DagPointFutureType::Restore {
                    lazy: Shared::new(ready),
                    cert: cert_clone,
                });
                if is_ok_to_send {
                    triggers_tx.send(this.downgrade()).ok();
                }
                this
            }
        }
    }

    fn acquire_validated(
        state: &InclusionState,
        info: PointInfo,
        cert: Cert,
        validated: ValidateResult,
    ) -> (DagPoint, PointStatusStored) {
        let id = info.id();
        match validated {
            ValidateResult::Valid => {
                let mut status = Self::new_valid_status(&info, &cert);
                state.acquire(id, &mut status);
                (
                    DagPoint::new_valid(info, cert, &status),
                    PointStatusStored::Valid(status),
                )
            }
            ValidateResult::TransInvalid(inv_dep) => {
                let mut status = Self::new_trans_invalid_status(&info, &cert, &inv_dep);
                state.acquire(id, &mut status);
                (
                    DagPoint::new_trans_invalid(info, cert, &status, inv_dep),
                    PointStatusStored::TransInvalid(status),
                )
            }
            ValidateResult::Invalid(reason) => {
                let mut status = PointStatusInvalid {
                    is_first_resolved: false,
                    has_proof: cert.has_proof(),
                    has_dag_round: reason.has_dag_round(),
                };
                state.acquire(id, &mut status);
                (
                    DagPoint::new_invalid(info, cert, &status, reason),
                    PointStatusStored::Invalid(status),
                )
            }
            ValidateResult::IllFormed(reason) => {
                let mut status = PointStatusIllFormed {
                    is_first_resolved: false,
                    has_proof: cert.has_proof(),
                    is_reason_final: reason.is_final(),
                };
                state.acquire(id, &mut status);
                (
                    DagPoint::new_ill_formed(*id, cert, &status, reason),
                    PointStatusStored::IllFormed(status),
                )
            }
        }
    }

    fn new_valid_status(info: &PointInfo, cert: &Cert) -> PointStatusValid {
        PointStatusValid {
            has_proof: cert.has_proof(),
            anchor_flags: Self::anchor_flags(info),
            ..Default::default()
        }
    }

    fn new_trans_invalid_status(
        info: &PointInfo,
        cert: &Cert,
        inv_dep: &InvalidDependency,
    ) -> PointStatusTransInvalid {
        PointStatusTransInvalid {
            is_first_resolved: false,
            has_proof: cert.has_proof(),
            has_dag_round: inv_dep.reason.has_dag_round(),
            anchor_flags: Self::anchor_flags(info),
            committed: None,
            root_cause: inv_dep.link.clone(),
            is_restored: false,
        }
    }

    fn anchor_flags(info: &PointInfo) -> AnchorFlags {
        let mut anchor_flags = AnchorFlags::empty();
        anchor_flags.set(AnchorFlags::Proof, info.is_anchor_proof());
        anchor_flags.set(AnchorFlags::Trigger, info.is_anchor_trigger());
        anchor_flags
    }

    fn gather_cert_deps(point_dag_round: &DagRound, info: &PointInfo) -> CertDirectDeps {
        let mut cert_deps = CertDirectDeps {
            includes: Vec::with_capacity(info.includes().len()),
            witness: Vec::with_capacity(info.witness().len()),
        };
        if let Some(r_1) = point_dag_round.prev().upgrade() {
            cert_deps.includes.extend(r_1.select(|(peer, loc)| {
                (info.includes().get(peer))
                    .and_then(|digest| loc.versions.get(digest).map(|a| (*digest, a.weak_cert())))
            }));
            if let Some(r_2) = r_1.prev().upgrade() {
                cert_deps.witness.extend(r_2.select(|(peer, loc)| {
                    info.witness().get(peer).and_then(|digest| {
                        loc.versions.get(digest).map(|a| (*digest, a.weak_cert()))
                    })
                }));
            }
        }
        cert_deps
    }

    async fn ok(
        self_weak_rx: oneshot::Receiver<WeakDagPointFuture>,
        triggers_tx: &mpsc::UnboundedSender<WeakDagPointFuture>,
        dag_point: DagPoint,
    ) -> TaskResult<DagPoint> {
        if super::commit::filter(&dag_point).is_some()
            && let Ok(self_weak) = self_weak_rx.await
        {
            triggers_tx.send(self_weak).ok();
        }
        Ok(dag_point)
    }

    fn finish(channel: oneshot::Sender<WeakDagPointFuture>, dpft: DagPointFutureType) -> Self {
        let this = Self(dpft);
        channel.send(this.downgrade()).ok();
        this
    }

    pub fn add_depender(&self, depender: &PeerId) {
        if let DagPointFutureType::Download { dependers_tx, .. } = &self.0 {
            // receiver is dropped upon completion
            _ = dependers_tx.send(*depender);
        }
    }

    pub fn resolve_download(&self, broadcast: &Point, ill_formed_reason: Option<&IllFormedReason>) {
        if let DagPointFutureType::Download { resolve, .. } = &self.0
            && let Some(oneshot) = resolve.take()
        {
            let result = match ill_formed_reason {
                None => DownloadResult::Verified(broadcast.clone()),
                Some(reason) => DownloadResult::IllFormed(
                    broadcast.clone(),
                    VerifyError::IllFormed(reason.clone()),
                ),
            };
            // receiver is dropped upon completion
            oneshot.send(result).ok();
        }
    }

    pub fn weak_cert(&self) -> WeakCert {
        match &self.0 {
            DagPointFutureType::Validate { cert, .. }
            | DagPointFutureType::Download { cert, .. }
            | DagPointFutureType::Restore { cert, .. } => cert.downgrade(),
        }
    }

    pub fn downgrade(&self) -> WeakDagPointFuture {
        WeakDagPointFuture(match &self.0 {
            DagPointFutureType::Validate { task, .. }
            | DagPointFutureType::Download { task, .. } => {
                let weak = task.weak_future().expect("must not be consumed");
                WeakDagPointFutureInner::Task(weak)
            }
            DagPointFutureType::Restore { lazy, .. } => {
                let weak = lazy.weak_future().expect("must not be consumed");
                WeakDagPointFutureInner::Lazy(weak)
            }
        })
    }
}

pub struct WeakDagPointFuture(WeakDagPointFutureInner);

enum WeakDagPointFutureInner {
    Task(WeakShared<Task<DagPoint>>),
    Lazy(WeakShared<BoxFuture<'static, TaskResult<DagPoint>>>),
}

impl future::Future for WeakDagPointFuture {
    type Output = TaskResult<Option<DagPoint>>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let polled = match &mut self.0 {
            WeakDagPointFutureInner::Task(task) => task.poll_unpin(cx),
            WeakDagPointFutureInner::Lazy(lazy) => lazy.poll_unpin(cx),
        };
        match polled {
            Poll::Ready(Some((Ok(result), _))) => Poll::Ready(Ok(Some(result))),
            Poll::Ready(Some((Err(Cancelled()), _))) => Poll::Ready(Err(Cancelled())),
            Poll::Ready(None) => Poll::Ready(Ok(None)),
            Poll::Pending => Poll::Pending,
        }
    }
}

mod local_rollback {
    use parking_lot::Mutex;

    use crate::models::Point;
    use crate::models::point_status::PointStatusStored;
    use crate::storage::MempoolStore;

    /// Orders one local production attempt's writes against its cancellation cleanup.
    pub struct LocalPointWrite {
        point: Point,
        store: MempoolStore,
        state: Mutex<LocalPointWriteState>,
    }

    enum LocalPointWriteState {
        Pending,
        Written,
        Cancelled,
    }

    impl LocalPointWrite {
        pub fn new(point: Point, store: MempoolStore) -> Self {
            Self {
                point,
                store,
                state: Mutex::new(LocalPointWriteState::Pending),
            }
        }

        pub fn insert(&self, status: &PointStatusStored) {
            let mut state = self.state.lock();
            if !matches!(*state, LocalPointWriteState::Pending) {
                return;
            }
            // hold the lock through the write so cancellation cannot delete before it finishes
            self.store.insert_point(&self.point, status);
            *state = LocalPointWriteState::Written;
        }

        pub fn rollback_with_status(&self, status: &PointStatusStored) {
            let state = self.state.lock();
            if !matches!(*state, LocalPointWriteState::Written) {
                return;
            }
            let info = self.point.info();
            (self.store).rollback_local_point_status(info.id(), Some(status), info.prev_digest());
            // keep Written: cancellation must still delete this record until the guard is disarmed
        }

        pub fn cancel_and_rollback(&self) {
            let mut state = self.state.lock();
            if matches!(*state, LocalPointWriteState::Written) {
                let info = self.point.info();
                (self.store).rollback_local_point_status(info.id(), None, info.prev_digest());
            }
            // prevent queued inserts and error rollbacks from recreating the deleted record
            *state = LocalPointWriteState::Cancelled;
        }
    }
}
