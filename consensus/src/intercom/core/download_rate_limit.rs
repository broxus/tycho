use std::num::NonZeroU8;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Semaphore, TryAcquireError};
use tycho_network::PeerId;
use tycho_util::FastDashMap;

use crate::engine::{MempoolConfig, NodeConfig};
use crate::intercom::core::query::permit::{QueryPermit, QueryPermits};

pub struct DownloaderLimits {
    map: FastDashMap<PeerId, DownloaderLimit>,
    download_peer_queries: NonZeroU8,
}

struct DownloaderLimit {
    semaphore: Arc<Semaphore>,
}

impl DownloaderLimits {
    pub fn new(conf: &MempoolConfig) -> Self {
        Self {
            map: FastDashMap::default(),
            download_peer_queries: conf.consensus.download_peer_queries,
        }
    }

    pub async fn get(&self, peer_id: &PeerId) -> DownloadPermit {
        let semaphore = {
            let entry = (self.map.entry(*peer_id)).or_insert_with(|| self.new_entry());
            entry.semaphore.clone()
        };
        let permit_or_closed = match semaphore.try_acquire() {
            Ok(permit) => Some(permit), // no alloc on fast path
            Err(TryAcquireError::NoPermits) => semaphore.acquire().await.ok(),
            Err(TryAcquireError::Closed) => None,
        };
        let permit = permit_or_closed.expect("never closed");
        permit.forget();
        DownloadPermit(semaphore)
    }

    fn new_entry(&self) -> DownloaderLimit {
        DownloaderLimit {
            semaphore: Arc::new(Semaphore::new(self.download_peer_queries.get() as _)),
        }
    }

    pub fn remove(&self, to_remove: &[PeerId]) {
        for peer_id in to_remove {
            self.map.remove(peer_id);
        }
    }
}

/// manual impl of [`tokio::sync::OwnedSemaphorePermit`] to not allocate on fast path
pub struct DownloadPermit(Arc<Semaphore>);
impl Drop for DownloadPermit {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}

pub struct UploaderLimits {
    map: FastDashMap<PeerId, UploaderLimit>,
    download_peer_queries: NonZeroU8,
    bytes_per_second: u64,
}

/// Doubles the rate limit until hard rejection
struct UploaderLimit {
    permits: QueryPermits,
    soft_rejected: u8,
    next_bytes_at: Instant,
}

impl UploaderLimits {
    pub fn new(conf: &MempoolConfig) -> Self {
        Self {
            map: FastDashMap::default(),
            download_peer_queries: conf.consensus.download_peer_queries,
            bytes_per_second: NodeConfig::get().upload_bytes_per_second.get(),
        }
    }

    /// `Ok(None)` is a soft rejection that does not require ban
    pub fn try_acquire(&self, peer_id: &PeerId) -> Result<Option<QueryPermit>, ()> {
        let mut entry = self.map.entry(*peer_id).or_insert_with(|| UploaderLimit {
            permits: QueryPermits::new(self.download_peer_queries),
            soft_rejected: 0,
            next_bytes_at: Instant::now(),
        });
        if Instant::now() < entry.next_bytes_at {
            return Ok(None);
        }
        match entry.permits.try_acquire() {
            Some(permit) => {
                entry.soft_rejected = 0;
                Ok(Some(permit))
            }
            None => {
                if entry.soft_rejected < self.download_peer_queries.get() {
                    entry.soft_rejected += 1;
                    Ok(None)
                } else {
                    Err(())
                }
            }
        }
    }

    pub fn try_charge_bytes(&self, peer_id: &PeerId, bytes: usize) -> bool {
        let Some(mut entry) = self.map.get_mut(peer_id) else {
            return false;
        };
        let now = Instant::now();
        if now < entry.next_bytes_at {
            return false;
        }
        let micros = ((bytes as u64).saturating_mul(1_000_000)).div_ceil(self.bytes_per_second);
        entry.next_bytes_at = now + Duration::from_micros(micros);
        true
    }

    pub fn remove(&self, to_remove: &[PeerId]) {
        for peer_id in to_remove {
            self.map.remove(peer_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::default_test_config;

    #[test]
    fn repeated_large_uploads_are_paced_by_bytes() {
        let conf = default_test_config();
        let limits = UploaderLimits::new(&conf.conf);
        let peer = PeerId([1; 32]);
        let mut admitted = 0;
        for _ in 0..100 {
            if let Some(permit) = limits.try_acquire(&peer).unwrap() {
                if limits.try_charge_bytes(&peer, 768 * 1024) {
                    admitted += 1;
                }
                drop(permit);
            }
        }
        assert_eq!(admitted, 1);
        eprintln!("admitted_bytes={}", admitted * 768 * 1024);
        std::thread::sleep(Duration::from_millis(400));
        let permit = limits.try_acquire(&peer).unwrap().unwrap();
        assert!(limits.try_charge_bytes(&peer, 768 * 1024));
        drop(permit);
    }
}
