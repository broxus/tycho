use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use futures_util::StreamExt;
use scopeguard::ScopeGuard;
use tokio::sync::mpsc;
use tracing::Instrument;
use tycho_util::compression::ZstdDecompressStream;
use tycho_util::futures::JoinTask;

pub(crate) const DECOMPRESSION_RATIO_LIMIT: u64 = 10;
const DECOMPRESSION_OUTPUT_CHUNK_SIZE: usize = 1024 * 1024;

#[derive(Clone, Copy)]
pub struct DownloadProgress {
    pub grace: Duration,
    pub min_bytes_per_second: Option<NonZeroU64>,
}

impl Default for DownloadProgress {
    fn default() -> Self {
        Self {
            grace: Duration::from_secs(30),
            min_bytes_per_second: NonZeroU64::new(256 * 1024),
        }
    }
}

pub trait DownloaderResponseHandle: Send + 'static {
    fn accept(self);
    fn reject(self);
}

#[expect(
    clippy::too_many_arguments,
    reason = "download callbacks and limits stay explicit"
)]
pub async fn download_and_decompress<S, T, H, E, DF, DFut, PF, FF>(
    target_size: NonZeroU64,
    chunk_size: NonZeroU32,
    parallel_requests: NonZeroUsize,
    max_download_size: NonZeroU64,
    progress: DownloadProgress,
    mut state: S,
    mut download_fn: DF,
    mut process_fn: PF,
    finalize_fn: FF,
) -> Result<T, DownloaderError<E>>
where
    S: Send + 'static,
    T: Send + 'static,
    E: std::error::Error + Send + 'static,
    H: DownloaderResponseHandle,
    DF: FnMut(u64) -> DFut,
    DFut: Future<Output = Result<(H, Bytes), E>> + Send + 'static,
    PF: FnMut(&mut S, &[u8]) -> Result<()> + Send + 'static,
    FF: FnOnce(S) -> Result<T> + Send + 'static,
{
    let target_size = target_size.get();
    let chunk_size = chunk_size.get() as usize;
    let max_download_size = max_download_size.get();

    if target_size > max_download_size {
        return Err(DownloaderError::DeclaredSizeLimitExceeded {
            target_size,
            limit: max_download_size,
        });
    }

    let (chunks_tx, mut chunks_rx) = mpsc::channel::<(H, Bytes)>(parallel_requests.get());

    let span = tracing::Span::current();
    let processing_task = tokio::task::spawn_blocking(move || {
        let _span = span.enter();

        let mut zstd_decoder = ZstdDecompressStream::new_bounded(DECOMPRESSION_OUTPUT_CHUNK_SIZE)
            .map_err(|e| DownloaderError::ProcessingFailed(e.into()))?;

        // Receive and process chunks
        let mut downloaded = 0u64;
        let mut decompressed = 0u64;
        while let Some((h, chunk)) = chunks_rx.blocking_recv() {
            let guard = scopeguard::guard(h, |handle| {
                handle.reject();
            });

            if chunk.len() > chunk_size {
                return Err(DownloaderError::TooBigChunk);
            }

            downloaded = downloaded
                .checked_add(chunk.len() as u64)
                .ok_or(DownloaderError::TooManyChunks)?;
            tracing::debug!(
                downloaded = %bytesize::ByteSize::b(downloaded),
                "got chunk"
            );

            if downloaded > target_size {
                return Err(DownloaderError::TooManyChunks);
            }

            let outcome = zstd_decoder
                .write_chunks(chunk.as_ref(), |output| {
                    let new_decompressed = decompressed.saturating_add(output.len() as u64);
                    if new_decompressed > max_download_size {
                        return std::ops::ControlFlow::Break(
                            DownloaderError::DecompressionLimitExceeded {
                                compressed_size: target_size,
                                decompressed_size: new_decompressed,
                                limit: max_download_size,
                            },
                        );
                    }
                    if let Err(error) = process_fn(&mut state, output) {
                        return std::ops::ControlFlow::Break(DownloaderError::ProcessingFailed(
                            error,
                        ));
                    }

                    decompressed = new_decompressed;
                    std::ops::ControlFlow::Continue(())
                })
                .map_err(|e| DownloaderError::ProcessingFailed(e.into()))?;

            if let std::ops::ControlFlow::Break(error) = outcome {
                return Err(error);
            }

            ScopeGuard::into_inner(guard).accept(); // defuse the guard
        }

        if target_size != downloaded {
            return Err(DownloaderError::SizeMismatch {
                target_size,
                downloaded,
            });
        }

        zstd_decoder
            .finish()
            .map_err(|e| DownloaderError::ProcessingFailed(e.into()))?;

        finalize_fn(state).map_err(DownloaderError::ProcessingFailed)
    });

    let span = tracing::Span::current();
    let stream = futures_util::stream::iter((0..target_size).step_by(chunk_size))
        .map(|offset| JoinTask::new(download_fn(offset).instrument(span.clone())))
        .buffered(parallel_requests.get());

    let mut stream = std::pin::pin!(stream);
    let mut download_error = None;
    let mut slow_download = false;
    let mut received = 0u64;
    let started = tokio::time::Instant::now();
    loop {
        let result = if let Some(rate) = progress.min_bytes_per_second {
            let allowance = Duration::from_secs_f64(received as f64 / rate.get() as f64);
            let deadline = started + progress.grace + allowance;
            tokio::select! {
                result = stream.next() => result,
                _ = tokio::time::sleep_until(deadline) => {
                    slow_download = true;
                    break;
                }
            }
        } else {
            stream.next().await
        };
        let Some(result) = result else { break };
        match result {
            Ok(chunk) => {
                received = received.saturating_add(chunk.1.len() as u64);
                if chunks_tx.send(chunk).await.is_err() {
                    break;
                }
            }
            Err(error) => {
                download_error = Some(error);
                break;
            }
        }
    }
    drop(chunks_tx);
    let processing_result = processing_task
        .await
        .map_err(|_e| DownloaderError::Cancelled)?;
    if slow_download {
        return Err(DownloaderError::SlowDownload);
    }
    if let Some(error) = download_error {
        return Err(DownloaderError::DownloadFailed(error));
    }
    processing_result
}

#[derive(Debug, thiserror::Error)]
pub enum DownloaderError<E> {
    #[error(transparent)]
    DownloadFailed(E),
    #[error(transparent)]
    ProcessingFailed(anyhow::Error),
    #[error("received too big chunk")]
    TooBigChunk,
    #[error("received too many chunks")]
    TooManyChunks,
    #[error("declared download size exceeds limit: target={target_size}, limit={limit}")]
    DeclaredSizeLimitExceeded { target_size: u64, limit: u64 },
    #[error("size mismatch (target size: {target_size}; downloaded: {downloaded})")]
    SizeMismatch { target_size: u64, downloaded: u64 },
    #[error(
        "decompressed data exceeds limit: compressed={compressed_size}, decompressed={decompressed_size}, limit={limit}"
    )]
    DecompressionLimitExceeded {
        compressed_size: u64,
        decompressed_size: u64,
        limit: u64,
    },
    #[error("operation cancelled")]
    Cancelled,
    #[error("stream download made insufficient progress")]
    SlowDownload,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::*;

    struct TestHandle;

    impl DownloaderResponseHandle for TestHandle {
        fn accept(self) {}
        fn reject(self) {}
    }

    #[derive(Debug, thiserror::Error)]
    #[error("injected download failure")]
    struct InjectedDownloadError;

    #[tokio::test(start_paused = true)]
    async fn slow_stream_is_stopped_after_progress_grace() {
        let compressed = Bytes::from(tycho_util::compression::zstd_compress_simple(b"small"));
        let size = NonZeroU64::new(compressed.len() as u64).unwrap();
        let chunk_size = NonZeroU32::new(compressed.len() as u32).unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let started_tx = Arc::new(std::sync::Mutex::new(Some(started_tx)));
        let task = tokio::spawn(download_and_decompress(
            size,
            chunk_size,
            NonZeroUsize::MIN,
            size,
            DownloadProgress::default(),
            Vec::<u8>::new(),
            move |_| {
                if let Some(started_tx) = started_tx.lock().unwrap().take() {
                    let _ = started_tx.send(());
                }
                let compressed = compressed.clone();
                async move {
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    Ok::<_, InjectedDownloadError>((TestHandle, compressed))
                }
            },
            |output: &mut Vec<u8>, chunk| {
                output.extend_from_slice(chunk);
                Ok(())
            },
            Ok,
        ));
        started_rx.await.unwrap();
        tokio::time::advance(Duration::from_secs(31)).await;
        let result = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("download kept waiting on a slow peer after its progress grace")
            .unwrap();
        assert!(matches!(result, Err(DownloaderError::SlowDownload)));
    }

    #[tokio::test(start_paused = true)]
    async fn stream_just_above_rate_floor_completes() {
        let compressed = Bytes::from(tycho_util::compression::zstd_compress_simple(b"small"));
        let size = NonZeroU64::new(compressed.len() as u64).unwrap();
        let first_len = compressed.len().div_ceil(2);
        let rate = NonZeroU64::new(first_len as u64).unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut started_tx = Some(started_tx);
        let task = tokio::spawn(download_and_decompress(
            size,
            NonZeroU32::new(first_len as u32).unwrap(),
            NonZeroUsize::MIN,
            size,
            DownloadProgress {
                grace: Duration::from_millis(100),
                min_bytes_per_second: Some(rate),
            },
            Vec::<u8>::new(),
            move |offset| {
                let compressed = compressed.clone();
                let signal = if offset > 0 { started_tx.take() } else { None };
                async move {
                    if let Some(tx) = signal {
                        let _ = tx.send(());
                        tokio::time::sleep(Duration::from_millis(950)).await;
                        Ok::<_, InjectedDownloadError>((TestHandle, compressed.slice(first_len..)))
                    } else {
                        Ok((TestHandle, compressed.slice(..first_len)))
                    }
                }
            },
            |output: &mut Vec<u8>, chunk| {
                output.extend_from_slice(chunk);
                Ok(())
            },
            Ok,
        ));
        started_rx.await.unwrap();
        tokio::time::advance(Duration::from_millis(950)).await;
        assert_eq!(task.await.unwrap().unwrap(), b"small");
    }

    #[tokio::test(start_paused = true)]
    async fn zero_rate_disables_stream_watchdog() {
        let compressed = Bytes::from(tycho_util::compression::zstd_compress_simple(b"small"));
        let size = NonZeroU64::new(compressed.len() as u64).unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut started_tx = Some(started_tx);
        let task = tokio::spawn(download_and_decompress(
            size,
            NonZeroU32::new(compressed.len() as u32).unwrap(),
            NonZeroUsize::MIN,
            size,
            DownloadProgress {
                grace: Duration::from_secs(1),
                min_bytes_per_second: None,
            },
            Vec::<u8>::new(),
            move |_| {
                if let Some(tx) = started_tx.take() {
                    let _ = tx.send(());
                }
                let compressed = compressed.clone();
                async move {
                    tokio::time::sleep(Duration::from_secs(31)).await;
                    Ok::<_, InjectedDownloadError>((TestHandle, compressed))
                }
            },
            |output: &mut Vec<u8>, chunk| {
                output.extend_from_slice(chunk);
                Ok(())
            },
            Ok,
        ));
        started_rx.await.unwrap();
        tokio::time::advance(Duration::from_secs(31)).await;
        assert_eq!(task.await.unwrap().unwrap(), b"small");
    }

    fn incompressible_frame() -> Bytes {
        const CHUNK_SIZE: usize = 1024 * 1024;
        let mut input = vec![0u8; 2 * CHUNK_SIZE];
        let mut random = 0x1234_5678_9abc_def0u64;
        for byte in &mut input {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            *byte = random as u8;
        }
        let compressed = Bytes::from(tycho_util::compression::zstd_compress_simple(&input));
        assert!(compressed.len() > CHUNK_SIZE);
        compressed
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_error_waits_for_blocking_processor_to_stop() {
        const CHUNK_SIZE: usize = 1024 * 1024;
        let compressed = incompressible_frame();

        let processing_started = Arc::new(AtomicBool::new(false));
        let processing_finished = Arc::new(AtomicBool::new(false));
        let result = download_and_decompress(
            NonZeroU64::new(compressed.len() as u64).unwrap(),
            NonZeroU32::new(CHUNK_SIZE as u32).unwrap(),
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(compressed.len() as u64).unwrap(),
            DownloadProgress::default(),
            (),
            {
                let compressed = compressed.clone();
                move |offset| {
                    let compressed = compressed.clone();
                    async move {
                        if offset == 0 {
                            Ok((TestHandle, compressed.slice(..CHUNK_SIZE)))
                        } else {
                            Err(InjectedDownloadError)
                        }
                    }
                }
            },
            {
                let processing_started = processing_started.clone();
                let processing_finished = processing_finished.clone();
                move |_, _| {
                    processing_started.store(true, Ordering::Release);
                    std::thread::sleep(Duration::from_millis(50));
                    processing_finished.store(true, Ordering::Release);
                    Ok(())
                }
            },
            Ok,
        )
        .await;

        assert!(matches!(result, Err(DownloaderError::DownloadFailed(_))));
        assert!(processing_started.load(Ordering::Acquire));
        assert!(
            processing_finished.load(Ordering::Acquire),
            "download returned before its blocking processor stopped"
        );
    }
}
