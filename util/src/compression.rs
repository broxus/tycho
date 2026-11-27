use std::fmt::{Debug, Display, Formatter};
use std::io::Write;
use std::mem::ManuallyDrop;
use std::ops::ControlFlow;

use zstd_safe::{CCtx, CParameter, DCtx, InBuffer, OutBuffer, ResetDirective, get_error_name};

type Result<T> = std::result::Result<T, ZstdError>;

#[derive(Clone, Copy)]
pub struct ZstdDecompress<'a> {
    input: &'a [u8],
    decompressed_size: Option<u64>,
}

impl<'a> ZstdDecompress<'a> {
    pub fn estimate_size(input: &'a [u8]) -> Result<Option<u64>> {
        const ZSTD_CONTENTSIZE_UNKNOWN: u64 = u64::MAX;
        const ZSTD_CONTENTSIZE_ERROR: u64 = u64::MAX - 1;

        if input.is_empty() {
            return Ok(Some(0));
        }

        // Try to decompress with known size from header
        let decompressed_size =
            unsafe { zstd_sys::ZSTD_getFrameContentSize(input.as_ptr().cast(), input.len() as _) };

        match decompressed_size {
            // TODO: Maybe forbid decompress when unknown?
            ZSTD_CONTENTSIZE_UNKNOWN => Ok(None),
            ZSTD_CONTENTSIZE_ERROR => Err(ZstdError::InvalidDecompressedSize {
                decompressed_size,
                input_size: input.len(),
            }),
            _ => Ok(Some(decompressed_size)),
        }
    }

    pub fn begin(input: &'a [u8]) -> Result<Self> {
        let decompressed_size = Self::estimate_size(input)?;
        Ok(Self {
            input,
            decompressed_size,
        })
    }

    pub fn with_known_size(input: &'a [u8], decompressed_size: Option<u64>) -> Self {
        Self {
            input,
            decompressed_size,
        }
    }

    pub fn decompressed_size(&self) -> Option<u64> {
        self.decompressed_size
    }

    pub fn decompress(self, output: &mut Vec<u8>) -> Result<()> {
        const MAX_SAFE_RESERVE: usize = 1 << 20;

        output.clear();
        if self.input.is_empty() {
            return Ok(());
        }

        if let Some(decompressed_size) = self.decompressed_size
            && decompressed_size <= MAX_SAFE_RESERVE as u64
        {
            output.reserve(decompressed_size as usize);
            zstd_safe::decompress(output, self.input).map_err(ZstdError::from_raw)?;
            Ok(())
        } else {
            // The header is untrusted for allocation. Grow with decoded output instead.
            let mut stream = ZstdDecompressStream::new(MAX_SAFE_RESERVE)?;
            stream.write(self.input, output)?;
            stream.finish()
        }
    }
}

/// tries to decompress data with known size from header, if it fails, fallbacks to streaming decompression
#[cfg(any(test, feature = "test"))]
pub fn zstd_decompress_simple(input: &[u8]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    ZstdDecompress::begin(input)?.decompress(&mut output)?;
    Ok(output)
}

/// Compresses the input data using zstd with the specified compression level.
/// Writes decompressed size into the output buffer.
pub fn zstd_compress(input: &[u8], output: &mut Vec<u8>, compression_level: i32) {
    output.clear();

    // Calculate the maximum compressed size
    let max_compressed_size = zstd_safe::compress_bound(input.len());

    // Resize the output vector to accommodate the maximum possible compressed size
    output.reserve_exact(max_compressed_size);

    // Perform the compression
    zstd_safe::compress(output, input, compression_level).expect("buffer size is set correctly");
}

/// Test utility for compression operations
#[cfg(any(test, feature = "test"))]
pub fn zstd_compress_simple(data: &[u8]) -> Vec<u8> {
    let mut compressed = Vec::new();
    zstd_compress(data, &mut compressed, 3);
    compressed
}

pub struct ZstdCompressedFile<W: Write> {
    writer: W,
    compressor: ZstdCompressStream<'static>,
    buffer: Vec<u8>,
}

impl<W: Write> ZstdCompressedFile<W> {
    pub fn new(writer: W, compression_level: i32, buffer_capacity: usize) -> Result<Self> {
        Ok(Self {
            writer,
            buffer: Vec::with_capacity(buffer_capacity),
            compressor: ZstdCompressStream::new(compression_level, buffer_capacity)?,
        })
    }

    /// Terminates the compression stream. All subsequent writes will fail.
    pub fn finish(mut self) -> std::io::Result<W> {
        self.finish_impl()?;

        let mut this = ManuallyDrop::new(self);
        let _buffer = std::mem::take(&mut this.buffer);

        // SAFETY: double-drops are prevented by putting `this` in a ManuallyDrop that is never dropped
        let writer = unsafe { std::ptr::read(&this.writer) };

        // SAFETY: double-drops are prevented by putting `this` in a ManuallyDrop that is never dropped
        let _compressor = unsafe { std::ptr::read(&this.compressor) };

        Ok(writer)
    }

    fn finish_impl(&mut self) -> std::io::Result<()> {
        self.compressor.finish(&mut self.buffer)?;
        if !self.buffer.is_empty() {
            self.writer.write_all(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }

    fn flush_buf(&mut self) -> std::io::Result<()> {
        if !self.buffer.is_empty() {
            if self.compressor.finished {
                return Err(std::io::Error::other("compressor already terminated"));
            }

            self.writer.write_all(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }
}

impl<W: Write> Write for ZstdCompressedFile<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.write_all(data).map(|_| data.len())
    }

    fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.compressor.write(data, &mut self.buffer)?;
        self.flush_buf()
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_buf()?;
        self.writer.flush()
    }
}

impl<W: Write> Drop for ZstdCompressedFile<W> {
    fn drop(&mut self) {
        if !self.compressor.finished {
            let _ = self.finish_impl();
        }
    }
}

pub struct ZstdCompressStream<'s> {
    cctx: CCtx<'s>,
    finished: bool,
    resize_by: usize,
}

impl ZstdCompressStream<'_> {
    /// # Arguments
    /// * `compression_level` - The compression level to use.
    /// * `resize_by` - The amount to resize the buffer by when it runs out of space.
    pub fn new(compression_level: i32, resize_by: usize) -> Result<Self> {
        let mut cctx = CCtx::create();
        cctx.set_parameter(CParameter::CompressionLevel(compression_level))
            .map_err(ZstdError::from_raw)?;

        Ok(Self {
            cctx,
            finished: false,
            resize_by,
        })
    }

    /// Sets the number of worker threads to use for compression.
    /// Can be called at any time.
    /// Setting `workers` to `>= 1` will make compression asynchronous.
    /// All compression will be done in background threads.
    /// So it's important to call `finish` before dropping the stream.
    pub fn multithreaded(&mut self, workers: u8) -> Result<()> {
        self.cctx
            .set_parameter(CParameter::NbWorkers(workers as _))
            .map_err(ZstdError::from_raw)?;

        Ok(())
    }

    pub fn write(&mut self, uncompressed: &[u8], compress_buffer: &mut Vec<u8>) -> Result<()> {
        const MODE: zstd_sys::ZSTD_EndDirective = zstd_sys::ZSTD_EndDirective::ZSTD_e_continue;
        if self.finished {
            return Err(ZstdError::StreamAlreadyFinished);
        }

        if uncompressed.is_empty() {
            return Ok(());
        }

        let mut input = InBuffer::around(uncompressed);

        // we check that there is spare space in the buffer, if it's true we fill spare space with zeroes
        // and then we compress the data
        // in the end of loop we resize the buffer to the actual size

        loop {
            let mut output = self.out_buffer(compress_buffer);

            self.cctx
                .compress_stream2(&mut output, &mut input, MODE)
                .map_err(ZstdError::from_raw)?;

            // from the https://facebook.github.io/zstd/zstd_manual.html
            //
            //   Select how many threads will be spawned to compress in parallel.
            //   When nbWorkers >= 1, triggers asynchronous mode when invoking ZSTD_compressStream*() :
            //   ZSTD_compressStream*() consumes input and flush output if possible, but immediately gives back control to caller,
            //   while compression is performed in parallel, within worker thread(s).
            //   (note : a strong exception to this rule is when first invocation of ZSTD_compressStream2() sets ZSTD_e_end :
            //    in which case, ZSTD_compressStream2() delegates to ZSTD_compress2(), which is always a blocking call).
            //   More workers improve speed, but also increase memory usage.
            //   Default value is `0`, aka "single-threaded mode" : no worker is spawned,
            //   compression is performed inside Caller's thread, and all invocations are blocking

            // For multithreaded compression, we should continue if there's more input to process

            if input.pos() >= input.src.len() {
                break Ok(());
            }
        }
    }

    fn out_buffer<'b>(&self, compress_buffer: &'b mut Vec<u8>) -> OutBuffer<'b, Vec<u8>> {
        // Ensure there's enough space in the output buffer
        let start = compress_buffer.len();
        // check if there is enough unused space in the buffer
        if compress_buffer.spare_capacity_mut().len() < self.resize_by {
            compress_buffer.reserve(self.resize_by);
        }

        OutBuffer::around_pos(compress_buffer, start)
    }

    pub fn finish(&mut self, compress_buffer: &mut Vec<u8>) -> Result<()> {
        if self.finished {
            return Ok(());
        }

        loop {
            let mut output = self.out_buffer(compress_buffer);

            let remaining = self
                .cctx
                .end_stream(&mut output)
                .map_err(ZstdError::from_raw)?;

            if remaining == 0 {
                self.finished = true;
                return Ok(());
            }
        }
    }

    /// Resets the compression context.
    /// You can again write data to the stream after calling this method.
    pub fn reset(&mut self) -> Result<()> {
        self.cctx
            .reset(ResetDirective::SessionOnly)
            .map_err(ZstdError::from_raw)?;
        self.finished = false;

        Ok(())
    }
}

pub struct ZstdDecompressStream<'s> {
    dctx: DCtx<'s>,
    resize_by: usize,
    output_chunk: Vec<u8>,
    finished: bool,
    failed: bool,
}

impl ZstdDecompressStream<'_> {
    pub fn new(resize_by: usize) -> Result<Self> {
        if resize_by == 0 {
            return Err(ZstdError::InvalidOutputBufferSize);
        }

        let mut dctx = DCtx::create();
        dctx.init().map_err(ZstdError::from_raw)?;

        Ok(Self {
            dctx,
            resize_by,
            output_chunk: Vec::new(),
            finished: false,
            failed: false,
        })
    }

    /// Creates a streaming decoder with fixed-size output pieces.
    /// `output_chunk_size` is the largest Rust output scratch allocation made by
    /// [`Self::write_chunks`].
    pub fn new_bounded(output_chunk_size: usize) -> Result<Self> {
        if output_chunk_size == 0 {
            return Err(ZstdError::InvalidOutputBufferSize);
        }

        let mut dctx = DCtx::create();
        dctx.init().map_err(ZstdError::from_raw)?;

        Ok(Self {
            dctx,
            resize_by: output_chunk_size,
            output_chunk: Vec::new(),
            finished: false,
            failed: false,
        })
    }

    /// Decompresses trusted streamed input into a caller-owned growing buffer.
    ///
    /// This method has no output-size policy. Untrusted streams should use a decoder constructed
    /// with [`Self::new_bounded`] and consume fixed-size pieces through [`Self::write_chunks`].
    pub fn write(&mut self, compressed: &[u8], decompress_buffer: &mut Vec<u8>) -> Result<()> {
        self.write_chunks(compressed, |output| {
            decompress_buffer.extend_from_slice(output);
            ControlFlow::<()>::Continue(())
        })
        .map(|_| ())
    }

    /// Decompresses into fixed-size pieces and delivers each piece before reusing the scratch
    /// buffer. The callback can stop decoding with [`ControlFlow::Break`], which lets callers
    /// enforce an absolute object or output policy before retaining or writing the piece.
    ///
    /// This method deliberately does not infer an expansion policy from input-call boundaries.
    /// Callers must track the complete stream and enforce their policy independently of network
    /// chunking.
    pub fn write_chunks<B>(
        &mut self,
        compressed: &[u8],
        mut consume: impl FnMut(&[u8]) -> ControlFlow<B>,
    ) -> Result<ControlFlow<B>> {
        if self.failed {
            return Err(ZstdError::StreamFailed);
        }
        if compressed.is_empty() {
            return Ok(ControlFlow::Continue(()));
        }
        if self.finished {
            return Err(ZstdError::StreamAlreadyFinished);
        }

        if self.output_chunk.len() != self.resize_by {
            self.output_chunk.resize(self.resize_by, 0);
        }

        let mut input = InBuffer::around(compressed);
        loop {
            let (remaining, written) = {
                let mut output = OutBuffer::around(self.output_chunk.as_mut_slice());
                let remaining = match self.dctx.decompress_stream(&mut output, &mut input) {
                    Ok(remaining) => remaining,
                    Err(error) => {
                        self.failed = true;
                        return Err(ZstdError::from_raw(error));
                    }
                };
                (remaining, output.pos())
            };

            if written != 0
                && let ControlFlow::Break(value) = consume(&self.output_chunk[..written])
            {
                self.failed = true;
                return Ok(ControlFlow::Break(value));
            }

            if remaining == 0 {
                if input.pos() != input.src.len() {
                    self.failed = true;
                    return Err(ZstdError::TrailingData);
                }
                self.finished = true;
                return Ok(ControlFlow::Continue(()));
            }

            // A full output buffer can leave decoded bytes pending even after all supplied input
            // was consumed. Keep flushing until zstd produces a partial buffer and needs more
            // input. This makes output independent of the caller's input chunk boundaries.
            if input.pos() == input.src.len() && written < self.resize_by {
                return Ok(ControlFlow::Continue(()));
            }
        }
    }

    /// Verifies that exactly one frame was completely decoded and flushed.
    ///
    /// This must be called after the final input byte. A successful `write` only means that all
    /// bytes supplied in that call were consumed; zstd may still require more input to complete
    /// the frame.
    pub fn finish(&self) -> Result<()> {
        if self.failed {
            Err(ZstdError::StreamFailed)
        } else if self.finished {
            Ok(())
        } else {
            Err(ZstdError::IncompleteFrame)
        }
    }

    /// Resets the decompression context.
    /// You can again write data to the stream after calling this method.
    pub fn reset(&mut self) -> Result<()> {
        self.dctx
            .reset(ResetDirective::SessionOnly)
            .map_err(ZstdError::from_raw)?;
        self.finished = false;
        self.failed = false;

        Ok(())
    }
}

#[derive(thiserror::Error, Debug)]
pub enum ZstdError {
    #[error("Zstd error: {0}")]
    Raw(#[from] RawCompressorError),

    #[error("Invalid decompressed size: {decompressed_size}, input size: {input_size}")]
    InvalidDecompressedSize {
        decompressed_size: u64,
        input_size: usize,
    },

    #[error("Stream already finished")]
    StreamAlreadyFinished,

    #[error("Compressed stream ended before the zstd frame was complete")]
    IncompleteFrame,

    #[error("Compressed stream contains trailing data or multiple frames")]
    TrailingData,

    #[error("Compressed stream decoder is in a failed state")]
    StreamFailed,

    #[error("Streaming decompression output buffer size must be non-zero")]
    InvalidOutputBufferSize,
}

impl From<ZstdError> for std::io::Error {
    fn from(value: ZstdError) -> Self {
        std::io::Error::other(value)
    }
}

impl ZstdError {
    fn from_raw(code: usize) -> Self {
        ZstdError::Raw(RawCompressorError { code })
    }
}

pub struct RawCompressorError {
    code: usize,
}

impl Debug for RawCompressorError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(get_error_name(self.code))
    }
}

impl Display for RawCompressorError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(get_error_name(self.code))
    }
}

impl std::error::Error for RawCompressorError {}

#[cfg(test)]
mod tests {
    use std::io::{Read, Seek};

    use rand::prelude::StdRng;
    use rand::{RngCore, SeedableRng};

    use super::*;

    #[test]
    fn test_zstd_compress_decompress() {
        let seed = 42; // I've asked the universe
        let mut rng = StdRng::seed_from_u64(seed);

        for size in [10, 1024, 1024 * 1024, 10 * 1024 * 1024] {
            let mut input = vec![0; size];
            // without rng it will trigger check for too high compression ratio
            rng.fill_bytes(input.as_mut_slice());

            let mut compressed = Vec::new();
            zstd_compress(&input, &mut compressed, 3);

            let decompressed = zstd_decompress_simple(&compressed).unwrap();
            assert_eq!(input, decompressed.as_slice());
        }

        let input = b"Hello, world!";
        let mut compressed = Vec::new();
        zstd_compress(input, &mut compressed, 3);
        let decompressed = zstd_decompress_simple(&compressed).unwrap();
        assert_eq!(input, decompressed.as_slice());

        let mut input = b"bad".to_vec();
        input.extend_from_slice(&compressed);
        zstd_decompress_simple(&input).unwrap_err();
    }

    #[test]
    fn test_streaming() {
        for size in [10usize, 1021, 1024, 1024 * 1024, 10 * 1024 * 1024] {
            let input = vec![0; size];
            check_compression(input, false);

            // NOTE: streaming compression will give slightly different results with one shot compression,
            // so we can't compare the compressed data directly, only that decompression works
        }

        let pseudo_random = (0..1024)
            .map(|i: u32| i.overflowing_mul(13).0 as u8)
            .collect::<Vec<_>>();
        check_compression(pseudo_random, false);

        let hello_world = Vec::from_iter(b"Hello, world!".repeat(1023));
        check_compression(hello_world, false);
    }

    // split on 2 tests because it's too long for a single test
    #[test]
    fn test_steaming_mt() {
        for size in [10usize, 1021, 1024, 1024 * 1024, 10 * 1024 * 1024] {
            let input = vec![0; size];
            check_compression(input, true);

            // NOTE: streaming compression will give slightly different results with one shot compression,
            // so we can't compare the compressed data directly, only that decompression works
        }

        let pseudo_random = (0..1024)
            .map(|i: u32| i.overflowing_mul(13).0 as u8)
            .collect::<Vec<_>>();
        check_compression(pseudo_random, true);

        let hello_world = Vec::from_iter(b"Hello, world!".repeat(1023));
        check_compression(hello_world, true);
    }

    fn check_compression(input: Vec<u8>, multithreaded: bool) {
        let mut compressor = ZstdCompressStream::new(3, 128).unwrap();
        if multithreaded {
            compressor.multithreaded(4).unwrap();
        }

        let mut compress_buffer = Vec::new();
        let mut result_buf = Vec::new();

        for chunk in input.chunks(1024) {
            compressor.write(chunk, &mut compress_buffer).unwrap();
            if compress_buffer.len() > 1024 {
                result_buf.extend_from_slice(&compress_buffer);
                compress_buffer.clear();
            }
        }
        compressor.finish(&mut compress_buffer).unwrap();
        result_buf.extend_from_slice(&compress_buffer);

        let decompressed = zstd_decompress_simple(&result_buf).unwrap();
        assert_eq!(input, decompressed);

        let decompressed = {
            let mut streaming_decoder = ZstdDecompressStream::new(128).unwrap();
            let mut decompressed = Vec::new();
            streaming_decoder
                .write(&result_buf, &mut decompressed)
                .unwrap();
            streaming_decoder.finish().unwrap();
            decompressed
        };
        assert_eq!(input, decompressed);
    }

    #[test]
    fn test_invalid_frames() {
        for malicious in malicious_files() {
            assert!(zstd_decompress_simple(&malicious).is_err());
        }
    }

    #[test]
    fn test_high_compression_ratio_is_valid() {
        let original = vec![b'A'; 1_000_000];
        let compressed = encode_all(&original, 3).unwrap();
        assert!(original.len() > compressed.len() * 10);
        assert_eq!(zstd_decompress_simple(&compressed).unwrap(), original);
    }

    fn malicious_files() -> Vec<Vec<u8>> {
        let mut files = Vec::new();

        // 1. Lie about content size (much larger)
        files.push(create_malicious_zstd(1_000_000_000, b"Small content"));

        // 2. Lie about content size (much smaller)
        files.push(create_malicious_zstd(
            10,
            b"This content is actually longer than claimed",
        ));

        // 3. Invalid content size
        files.push(vec![
            0x28, 0xB5, 0x2F, 0xFD, 0x40, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ]);

        // 4. Truncated file
        let truncated_content = b"This file will be truncated";
        let mut truncated_compressed = encode_all(truncated_content.as_slice(), 3).unwrap();
        truncated_compressed.truncate(truncated_compressed.len() / 2);
        files.push(truncated_compressed);

        files
    }

    fn encode_all(input: &[u8], level: i32) -> Result<Vec<u8>> {
        let mut compressed = Vec::new();
        zstd_compress(input, &mut compressed, level);
        Ok(compressed)
    }

    fn create_malicious_zstd(content_size: u64, actual_content: &[u8]) -> Vec<u8> {
        let mut compressed = encode_all(actual_content, 3).unwrap();

        // Modify the Frame_Header_Descriptor to use an 8-byte content size
        compressed[4] = (compressed[4] & 0b11000000) | 0b00000011;

        // Insert the fake content size (8 bytes, little-endian)
        compressed.splice(5..9, content_size.to_le_bytes());

        compressed
    }

    #[test]
    fn test_decode_chunked() {
        let mut rng = StdRng::seed_from_u64(42);
        let mut data = Vec::with_capacity(10 * 1024 * 1024);
        let mut pseudo_rand_patern = vec![0; 1024 * 1024];
        rng.fill_bytes(&mut pseudo_rand_patern);

        for _ in 0..10 {
            data.extend_from_slice(&pseudo_rand_patern);
        }

        let compressed = encode_all(&data, 3).unwrap();
        let mut decompressed = Vec::new();

        let mut decompressor = ZstdDecompressStream::new(128).unwrap();
        for chunk in compressed.chunks(1024) {
            decompressor.write(chunk, &mut decompressed).unwrap();
        }
        decompressor.finish().unwrap();

        assert_eq!(data, decompressed);
    }

    #[test]
    fn bounded_streaming_is_independent_of_input_chunking() {
        let mut original = vec![0u8; 2 * 1024 * 1024];
        let mut random_tail = vec![0u8; 4 * 1024 * 1024];
        StdRng::seed_from_u64(43).fill_bytes(&mut random_tail);
        original.extend_from_slice(&random_tail);
        let compressed = encode_all(&original, 3).unwrap();
        assert!(original.len() > compressed.len());

        let mut decompressed = Vec::new();
        let mut stream = ZstdDecompressStream::new_bounded(1024 * 1024).unwrap();

        for chunk in compressed.chunks(128 * 1024) {
            assert!(matches!(
                stream
                    .write_chunks(chunk, |output| {
                        decompressed.extend_from_slice(output);
                        ControlFlow::<()>::Continue(())
                    })
                    .unwrap(),
                ControlFlow::Continue(())
            ));
        }
        stream.finish().unwrap();
        assert_eq!(decompressed, original);
    }

    #[test]
    fn streaming_decoder_requires_one_complete_frame_without_trailing_data() {
        let original = b"strict streamed zstd frame boundary";
        let compressed = encode_all(original, 3).unwrap();

        for split in 0..=compressed.len() {
            let mut output = Vec::new();
            let mut stream = ZstdDecompressStream::new_bounded(7).unwrap();
            stream.write(&compressed[..split], &mut output).unwrap();
            stream.write(&compressed[split..], &mut output).unwrap();
            stream.finish().unwrap();
            assert_eq!(output, original, "valid frame failed at split {split}");
        }

        for end in 0..compressed.len() {
            let mut output = Vec::new();
            let mut stream = ZstdDecompressStream::new_bounded(7).unwrap();
            let write_result = stream.write(&compressed[..end], &mut output);
            assert!(
                write_result.is_err() || stream.finish().is_err(),
                "truncated frame was accepted at length {end}"
            );
        }

        let mut with_suffix = compressed.clone();
        with_suffix.extend_from_slice(b"suffix");
        let mut output = Vec::new();
        let mut stream = ZstdDecompressStream::new_bounded(7).unwrap();
        assert!(matches!(
            stream.write(&with_suffix, &mut output),
            Err(ZstdError::TrailingData)
        ));
        assert!(matches!(stream.finish(), Err(ZstdError::StreamFailed)));

        let mut output = Vec::new();
        let mut stream = ZstdDecompressStream::new_bounded(7).unwrap();
        stream.write(&compressed, &mut output).unwrap();
        stream.finish().unwrap();
        stream.write(&[], &mut output).unwrap();
        assert!(matches!(
            stream.write(b"suffix", &mut output),
            Err(ZstdError::StreamAlreadyFinished)
        ));

        let mut concatenated = compressed.clone();
        concatenated.extend_from_slice(&compressed);
        let mut output = Vec::new();
        let mut stream = ZstdDecompressStream::new_bounded(7).unwrap();
        assert!(matches!(
            stream.write(&concatenated, &mut output),
            Err(ZstdError::TrailingData)
        ));

        let empty_frame = encode_all(&[], 3).unwrap();
        let mut output = Vec::new();
        let mut stream = ZstdDecompressStream::new_bounded(1).unwrap();
        stream.write(&empty_frame, &mut output).unwrap();
        stream.finish().unwrap();
        assert!(output.is_empty());

        stream.reset().unwrap();
        stream.write(&compressed, &mut output).unwrap();
        stream.finish().unwrap();
        assert_eq!(output, original);
    }

    #[test]
    fn buffered_compress_decompress() {
        const BUFFER_LEN: usize = 64 << 20; // 64 MB

        // Prepare
        let mut rng = StdRng::seed_from_u64(42);
        let mut original = vec![0; 4 << 20];
        rng.fill_bytes(&mut original);

        // Try each kind of prealloc: small, exact, huge
        for prealloc in [1024, 4194409, BUFFER_LEN] {
            // Compress
            let mut compressed = Vec::new();
            {
                let file = tempfile::tempfile().unwrap();
                file.set_len(prealloc as _).unwrap();
                let file = ZstdCompressedFile::new(file, 9, BUFFER_LEN).unwrap();

                let mut buffer = std::io::BufWriter::with_capacity(BUFFER_LEN, file);
                for chunk in original.chunks(2048) {
                    buffer.write_all(chunk).unwrap();
                }

                let file = buffer.into_inner().map_err(|e| e.into_error()).unwrap();
                let mut file = file.finish().unwrap();
                file.flush().unwrap();

                let file_size = file.stream_position().unwrap();
                file.set_len(file_size).unwrap(); // <- Truncate after prealloc

                file.seek(std::io::SeekFrom::Start(0)).unwrap();

                #[allow(clippy::verbose_file_reads)]
                file.read_to_end(&mut compressed).unwrap();
            }

            // Decompress
            {
                let mut stream = ZstdDecompressStream::new(1 << 20).unwrap();

                let mut decompressed = Vec::new();
                let mut decompressed_chunk = Vec::new();
                for chunk in compressed.chunks(1 << 20) {
                    decompressed_chunk.clear();
                    stream.write(chunk, &mut decompressed_chunk).unwrap();

                    decompressed.extend_from_slice(&decompressed_chunk);
                }
                stream.finish().unwrap();

                assert_eq!(decompressed, original);
            }
        }
    }
}
