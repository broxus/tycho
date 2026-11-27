use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use tracing::Instrument;
use tycho_network::{PeerId, Response, Service, ServiceRequest, try_handle_prefix};
use tycho_types::models::ShardIdent;
use tycho_util::FastDashMap;
use tycho_util::futures::BoxFutureOrNoop;

use crate::tracing_targets;
use crate::validator::ValidationSessionId;
use crate::validator::proto::rpc;
use crate::validator::rpc::ExchangeSignatures;

pub struct ValidatorService<E> {
    pub shard_ident: ShardIdent,
    pub session_id: ValidationSessionId,
    pub exchanger: Weak<E>,
    pub(crate) query_limits: Arc<ValidatorQueryLimits>,
}

#[derive(Default)]
pub(crate) struct ValidatorQueryLimits {
    by_peer: FastDashMap<PeerId, QueryWindow>,
}

struct QueryWindow {
    until: Instant,
    remaining: u8,
}

impl ValidatorQueryLimits {
    // Normal exchange sends one signature per block. A generous burst still bounds
    // strict Ed25519 checks from one session member to 64 per second.
    fn allows(&self, peer_id: &PeerId, now: Instant) -> bool {
        const WINDOW: Duration = Duration::from_secs(1);
        const BURST: u8 = 64;
        let mut entry = self.by_peer.entry(*peer_id).or_insert(QueryWindow {
            until: now + WINDOW,
            remaining: BURST,
        });
        if now >= entry.until {
            entry.until = now + WINDOW;
            entry.remaining = BURST;
        }
        if entry.remaining == 0 {
            return false;
        }
        entry.remaining -= 1;
        true
    }
}

impl<E: ExchangeSignatures> ValidatorService<E> {
    fn handle_exchange_signatures(
        &self,
        peer_id: &PeerId,
        block_seqno: u32,
        signature: Arc<[u8; 64]>,
    ) -> BoxFutureOrNoop<Option<Response>> {
        if !self.query_limits.allows(peer_id, Instant::now()) {
            return BoxFutureOrNoop::Noop;
        }
        let Some(exchanger) = self.exchanger.upgrade() else {
            return BoxFutureOrNoop::Noop;
        };

        let peer_id = *peer_id;
        BoxFutureOrNoop::future(
            async move {
                match exchanger
                    .exchange_signatures(&peer_id, block_seqno, signature)
                    .await
                {
                    Ok(res) => Some(Response::from_tl(res)),
                    Err(e) => {
                        // and the log will be full of these warnings.
                        tracing::debug!(
                            target: tracing_targets::VALIDATOR,
                            %peer_id,
                            block_seqno,
                            "failed to exchange signatures: {e:?}",
                        );
                        None
                    }
                }
            }
            .instrument(tracing::Span::current()),
        )
    }
}

impl<E> Clone for ValidatorService<E> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            shard_ident: self.shard_ident,
            session_id: self.session_id,
            exchanger: self.exchanger.clone(),
            query_limits: self.query_limits.clone(),
        }
    }
}

impl<E> Service<ServiceRequest> for ValidatorService<E>
where
    E: ExchangeSignatures,
{
    type QueryResponse = Response;
    type OnQueryFuture = BoxFutureOrNoop<Option<Self::QueryResponse>>;
    type OnMessageFuture = futures_util::future::Ready<()>;

    #[tracing::instrument(
        name = "on_validator_query",
        skip_all,
        fields(
            shard_ident = %self.shard_ident,
            session_id = ?self.session_id,
        )
    )]
    fn on_query(&self, req: ServiceRequest) -> Self::OnQueryFuture {
        let (constructor, body) = match try_handle_prefix(&req) {
            Ok(rest) => rest,
            Err(e) => {
                tracing::debug!(
                    target: tracing_targets::VALIDATOR,
                    "failed to deserializer query: {e}",
                );
                return BoxFutureOrNoop::Noop;
            }
        };

        tycho_network::match_tl_request!(body, tag = constructor, {
            rpc::ExchangeSignaturesOwned as r => {
                tracing::trace!(
                    target: tracing_targets::VALIDATOR,
                    block_seqno = r.block_seqno,
                    "exchangeSignatures",
                );
                self.handle_exchange_signatures(&req.metadata.peer_id, r.block_seqno, r.signature)
            }
        }, e => {
            tracing::debug!(
                target: tracing_targets::VALIDATOR,
                "failed to deserializer query: {e}",
            );
            BoxFutureOrNoop::Noop
        })
    }

    #[inline]
    fn on_message(&self, _: ServiceRequest) -> Self::OnMessageFuture {
        futures_util::future::ready(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct CountingExchanger(AtomicUsize);

    impl ExchangeSignatures for CountingExchanger {
        type Err = ();

        async fn exchange_signatures(
            &self,
            _peer_id: &PeerId,
            _block_seqno: u32,
            _signature: Arc<[u8; 64]>,
        ) -> Result<crate::validator::proto::Exchange, Self::Err> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(crate::validator::proto::Exchange::Cached)
        }
    }

    #[test]
    fn one_peer_cannot_trigger_unbounded_signature_checks() {
        let limits = ValidatorQueryLimits::default();
        let now = Instant::now();
        let peer = PeerId([1; 32]);
        let other = PeerId([2; 32]);
        let admitted = (0..1000).filter(|_| limits.allows(&peer, now)).count();
        assert_eq!(admitted, 64);
        assert!(limits.allows(&other, now));
        assert!(limits.allows(&peer, now + Duration::from_secs(1)));
    }

    #[tokio::test]
    async fn service_drops_excess_queries_before_signature_exchange() {
        let exchanger = Arc::new(CountingExchanger(AtomicUsize::new(0)));
        let service = ValidatorService {
            shard_ident: ShardIdent::MASTERCHAIN,
            session_id: (1, 1),
            exchanger: Arc::downgrade(&exchanger),
            query_limits: Default::default(),
        };
        let peer = PeerId([1; 32]);
        for _ in 0..1000 {
            service
                .handle_exchange_signatures(&peer, 1, Arc::new([0; 64]))
                .await;
        }
        assert_eq!(exchanger.0.load(Ordering::Relaxed), 64);
    }
}
