//! Multi-frame zstd writer.
//!
//! The payload is split into independently compressed zstd frames, written
//! back to back, so that readers can decompress frames in parallel. The frames
//! are compressed on a pool of workers while the caller keeps filling the next
//! one, and written to the output in input order on the caller's thread.
use {
    crate::buffer_pool::BufferPool,
    agave_worker_pool::{WorkerPool, WorkerPoolConfig},
    crossbeam_channel::{Receiver, Sender, bounded},
    std::{
        cell::RefCell,
        collections::VecDeque,
        io::{self, Write},
        mem,
        num::NonZeroUsize,
    },
};

const MAX_ZSTD_FRAME_SIZE: u32 = 1 << 30;

// Uncompressed bytes per zstd frame. 32 MiB keeps compression loss below ~0.02
// while giving parallel decompressors enough chunk size.
pub const ZSTD_FRAME_SIZE: u32 = 32 * 1024 * 1024;

/// Compressors used for snapshot archives. On 10 GiB of devnet account storage (EPYC 9555P,
/// default level), 1 compressor archives at 1.1 GB/s, 2 at 2.2 GB/s, 4 at 4.2 GB/s and 8 at
/// 5.2 GB/s, where filling the frames on the caller's thread becomes the limit. 4 takes most of
/// the gain for 4 cores of a validator that is replaying at the same time.
pub(crate) const NUM_ZSTD_COMPRESSORS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

/// Bounds the memory of a writer: each frame in flight holds up to twice its frame size, so 16
/// compressors of `ZSTD_FRAME_SIZE` frames hold about 2 GiB.
const MAX_ZSTD_COMPRESSORS: usize = 16;

/// One frame being compressed and one queued per compressor, so a compressor doesn't wait for the
/// caller to fill its next frame.
const FRAMES_IN_FLIGHT_PER_COMPRESSOR: usize = 2;

type CompressedFrame = Vec<u8>;

struct CompressJob {
    frame: Vec<u8>,
    compressed_sender: Sender<io::Result<CompressedFrame>>,
}

/// Compresses a byte stream into independent zstd frames of `frame_size`
/// uncompressed bytes each, written back to back.
///
/// Peak memory is the frame being filled plus, for each frame in flight, its
/// input and its compressed output: about
/// `(1 + 2 * FRAMES_IN_FLIGHT_PER_COMPRESSOR * num_compressors) * frame_size`,
/// 544 MiB for 4 compressors of `ZSTD_FRAME_SIZE` frames.
pub struct MultiFrameZstdWriter<W: Write> {
    inner: W,
    frame_size: usize,
    /// The frame being filled
    buf: Vec<u8>,
    compressors: WorkerPool<CompressJob>,
    buffers: BufferPool,
    max_frames_in_flight: usize,
    /// Receivers of the compressed frames in flight, in the input order
    pending_frames: VecDeque<Receiver<io::Result<CompressedFrame>>>,
    /// Set once a frame failed to compress or to be written. No later frame is written.
    failed: bool,
}

impl<W: Write> MultiFrameZstdWriter<W> {
    pub fn new(
        inner: W,
        compression_level: i32,
        frame_size: u32,
        num_compressors: NonZeroUsize,
    ) -> io::Result<Self> {
        if frame_size == 0 || frame_size > MAX_ZSTD_FRAME_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid zstd frame size: {frame_size}"),
            ));
        }
        if num_compressors.get() > MAX_ZSTD_COMPRESSORS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("too many zstd compressors: {num_compressors}"),
            ));
        }
        let frame_size = frame_size as usize;
        let buffers = BufferPool::new(frame_size);
        // Created here so that a failure is returned to the caller instead of panicking a worker.
        let compression_contexts = (0..num_compressors.get())
            .map(|_| zstd::bulk::Compressor::new(compression_level))
            .collect::<io::Result<Vec<_>>>()?;
        let compression_contexts = RefCell::new(compression_contexts);
        let max_frames_in_flight = num_compressors
            .get()
            .saturating_mul(FRAMES_IN_FLIGHT_PER_COMPRESSOR);
        let compressors = WorkerPool::spawn(
            WorkerPoolConfig {
                // Holds every frame in flight, so the in-flight limit alone applies backpressure.
                job_queue_capacity: NonZeroUsize::new(max_frames_in_flight)
                    .expect("at least one compressor"),
                ..WorkerPoolConfig::new("solZstdEnc", num_compressors)
            },
            |_worker_id| {
                let mut encoder = FrameEncoder {
                    compressor: compression_contexts
                        .borrow_mut()
                        .pop()
                        .expect("one compression context per worker"),
                    buffers: buffers.clone(),
                };
                move |job: CompressJob| encoder.encode(job)
            },
        )?;
        assert!(compression_contexts.borrow().is_empty());
        Ok(Self {
            inner,
            frame_size,
            buf: buffers.get(),
            compressors,
            buffers,
            max_frames_in_flight,
            pending_frames: VecDeque::with_capacity(max_frames_in_flight),
            failed: false,
        })
    }

    /// Writes every frame, including the partial one, and returns the output without flushing it.
    pub fn finish(mut self) -> io::Result<W> {
        self.write_all_frames()?;
        Ok(self.inner)
    }

    /// Queues the partial frame, then writes every frame in flight.
    fn write_all_frames(&mut self) -> io::Result<()> {
        self.queue_frame()?;
        while !self.pending_frames.is_empty() {
            self.write_oldest_frame()?;
        }
        Ok(())
    }

    /// Hands the frame being filled to the compressors, if it holds any data.
    fn queue_frame(&mut self) -> io::Result<()> {
        self.check_not_failed()?;
        if self.buf.is_empty() {
            return Ok(());
        }
        // Writes the frames already compressed, to keep the output busy and free their memory.
        while self.is_oldest_frame_ready() {
            self.write_oldest_frame()?;
        }
        // Backpressure: wait for the oldest frame once the in-flight limit is reached.
        if self.pending_frames.len() == self.max_frames_in_flight {
            self.write_oldest_frame()?;
        }
        assert!(self.pending_frames.len() < self.max_frames_in_flight);

        let (compressed_sender, compressed_receiver) = bounded(1);
        let frame = mem::replace(&mut self.buf, self.buffers.get());
        self.compressors.send(CompressJob {
            frame,
            compressed_sender,
        });
        self.pending_frames.push_back(compressed_receiver);
        Ok(())
    }

    fn is_oldest_frame_ready(&self) -> bool {
        self.pending_frames
            .front()
            .is_some_and(|receiver| !receiver.is_empty())
    }

    /// Waits for the oldest frame in flight and writes it to the output.
    fn write_oldest_frame(&mut self) -> io::Result<()> {
        let receiver = self.pending_frames.pop_front().expect("a frame in flight");
        let result = match receiver.recv() {
            Ok(Ok(compressed)) => {
                let result = self.inner.write_all(&compressed);
                self.buffers.put(compressed);
                result
            }
            Ok(Err(err)) => Err(err),
            Err(_) => Err(io::Error::other("zstd compressor thread exited")),
        };
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn check_not_failed(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("an earlier zstd frame failed"));
        }
        Ok(())
    }
}

impl<W: Write> Write for MultiFrameZstdWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.check_not_failed()?;
        if self.buf.len() == self.frame_size {
            self.queue_frame()?;
        }
        assert!(self.buf.len() < self.frame_size);

        let take = self
            .frame_size
            .saturating_sub(self.buf.len())
            .min(data.len());
        self.buf.extend_from_slice(&data[..take]);
        Ok(take)
    }

    /// Cuts the frame being filled, writes every frame in flight and flushes the output.
    fn flush(&mut self) -> io::Result<()> {
        self.write_all_frames()?;
        self.inner.flush()
    }
}

/// The state of a compressing worker.
struct FrameEncoder {
    compressor: zstd::bulk::Compressor<'static>,
    buffers: BufferPool,
}

impl FrameEncoder {
    fn encode(&mut self, job: CompressJob) {
        let result = self.compress_frame(&job.frame);
        // The writer may be dropped before it takes the result, which is then not needed.
        let _ = job.compressed_sender.send(result);
        self.buffers.put(job.frame);
    }

    fn compress_frame(&mut self, frame: &[u8]) -> io::Result<CompressedFrame> {
        assert!(!frame.is_empty());
        let mut output = self.buffers.get();
        output.reserve(zstd::zstd_safe::compress_bound(frame.len()));
        let compressed_size = self.compressor.compress_to_buffer(frame, &mut output)?;
        assert_eq!(compressed_size, output.len());
        Ok(output)
    }
}

#[cfg(test)]
#[allow(clippy::arithmetic_side_effects)]
mod tests {
    use {
        super::*,
        crate::{
            ArchiveFormat, ArchiveFormatDecompressor, ZstdConfig,
            parallel_zstd::{NUM_DECODERS, ParallelZstdReader},
        },
        std::{
            io::{BufReader, Cursor, Read},
            rc::Rc,
            sync::mpsc,
            thread,
            time::Duration,
        },
    };

    const TEST_FRAME_SIZE: u32 = 64 * 1024;

    fn test_data(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| {
                if (i / 256) % 2 == 0 {
                    (i / 64) as u8
                } else {
                    (i as u32).wrapping_mul(2654435761) as u8
                }
            })
            .collect()
    }

    fn compress(data: &[u8], frame_size: u32) -> Vec<u8> {
        let mut writer =
            MultiFrameZstdWriter::new(Vec::new(), 1, frame_size, compressors(3)).unwrap();
        writer.write_all(data).unwrap();
        writer.finish().unwrap()
    }

    fn walk_frames(archive: &[u8]) -> Vec<(usize, usize)> {
        let mut frames = Vec::new();
        let mut offset = 0;
        while offset < archive.len() {
            let rest = &archive[offset..];
            let compressed_size = zstd::zstd_safe::find_frame_compressed_size(rest).unwrap();
            let decompressed_size = zstd::zstd_safe::get_frame_content_size(rest)
                .unwrap()
                .expect("frame header carries decompressed size")
                as usize;
            frames.push((compressed_size, decompressed_size));
            offset += compressed_size;
        }
        frames
    }

    #[test]
    fn test_roundtrip_byte_identity() {
        let data = test_data(10 * TEST_FRAME_SIZE as usize + 12345);
        let archive = compress(&data, TEST_FRAME_SIZE);
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_frame_boundaries_walkable() {
        let data = test_data(10 * TEST_FRAME_SIZE as usize + 12345);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 11);
        for &(_, decompressed_size) in &frames[..10] {
            assert_eq!(decompressed_size, TEST_FRAME_SIZE as usize);
        }
        assert_eq!(frames[10].1, 12345);
        let total: usize = frames.iter().map(|&(_, d)| d).sum();
        assert_eq!(total, data.len());
    }

    #[test]
    fn test_frames_independently_decompressible() {
        let data = test_data(4 * TEST_FRAME_SIZE as usize + 999);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let mut offset = 0usize;
        let mut decompressed_offset = 0usize;
        for (compressed_size, decompressed_size) in walk_frames(&archive) {
            let frame = &archive[offset..offset + compressed_size];
            assert_eq!(
                zstd::bulk::decompress(frame, decompressed_size).unwrap(),
                data[decompressed_offset..decompressed_offset + decompressed_size]
            );
            offset += compressed_size;
            decompressed_offset += decompressed_size;
        }
    }

    #[test]
    fn test_archive_read_path_decodes_multiframe() {
        let data = test_data(3 * TEST_FRAME_SIZE as usize + 777);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let mut decompressor = ArchiveFormatDecompressor::new(
            ArchiveFormat::TarZstd {
                config: ZstdConfig::default(),
            },
            BufReader::new(Cursor::new(archive)),
        )
        .unwrap();
        let mut decompressed = Vec::new();
        decompressor.read_to_end(&mut decompressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_empty_input() {
        let archive = compress(&[], TEST_FRAME_SIZE);
        assert!(archive.is_empty());
    }

    #[test]
    fn test_exact_frame_multiple() {
        let data = test_data(4 * TEST_FRAME_SIZE as usize);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 4);
        assert!(frames.iter().all(|&(_, d)| d == TEST_FRAME_SIZE as usize));
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_input_smaller_than_frame() {
        let data = test_data(1000);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].1, 1000);
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_flush_cuts_frame() {
        let data = test_data(1000);
        let mut writer =
            MultiFrameZstdWriter::new(Vec::new(), 1, TEST_FRAME_SIZE, compressors(3)).unwrap();
        writer.write_all(&data[..400]).unwrap();
        writer.flush().unwrap();
        writer.write_all(&data[400..]).unwrap();
        let archive = writer.finish().unwrap();
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].1, 400);
        assert_eq!(frames[1].1, 600);
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_invalid_frame_size_rejected() {
        let one = compressors(1);
        assert!(MultiFrameZstdWriter::new(Vec::new(), 1, 0, one).is_err());
        assert!(MultiFrameZstdWriter::new(Vec::new(), 1, MAX_ZSTD_FRAME_SIZE + 1, one).is_err());
    }

    #[test]
    fn test_too_many_compressors_rejected() {
        let max = compressors(MAX_ZSTD_COMPRESSORS);
        let over = compressors(MAX_ZSTD_COMPRESSORS + 1);
        assert!(MultiFrameZstdWriter::new(Vec::new(), 1, TEST_FRAME_SIZE, max).is_ok());
        assert!(MultiFrameZstdWriter::new(Vec::new(), 1, TEST_FRAME_SIZE, over).is_err());
    }

    fn compressors(num: usize) -> NonZeroUsize {
        NonZeroUsize::new(num).unwrap()
    }

    /// The writer before frames were compressed in parallel: one compression context compresses
    /// each full frame on the caller's thread.
    fn serial_reference(data: &[u8], level: i32, frame_size: u32) -> Vec<u8> {
        let mut compressor = zstd::bulk::Compressor::new(level).unwrap();
        data.chunks(frame_size as usize)
            .flat_map(|frame| compressor.compress(frame).unwrap())
            .collect()
    }

    /// Writes `data` in pieces of `write_size` bytes, each with a single `write` call when
    /// possible, so that writes straddle frame boundaries.
    fn compress_in_pieces(
        data: &[u8],
        level: i32,
        num_compressors: usize,
        write_size: usize,
    ) -> Vec<u8> {
        let mut writer = MultiFrameZstdWriter::new(
            Vec::new(),
            level,
            TEST_FRAME_SIZE,
            compressors(num_compressors),
        )
        .unwrap();
        for piece in data.chunks(write_size) {
            writer.write_all(piece).unwrap();
        }
        writer.finish().unwrap()
    }

    #[test]
    fn test_matches_serial_reference() {
        let frame = TEST_FRAME_SIZE as usize;
        let lens = [0, 1, frame - 1, frame, frame + 1, 10 * frame + 12345];
        let write_sizes = [1, 7, 4099, frame - 1, frame + 1, 3 * frame];
        let default_level = ZstdConfig::default().compression_level;
        for len in lens {
            let data = test_data(len);
            for level in [1, default_level] {
                let expected = serial_reference(&data, level, TEST_FRAME_SIZE);
                for num_compressors in [1, 2, 3, 8] {
                    for write_size in write_sizes {
                        let archive = compress_in_pieces(&data, level, num_compressors, write_size);
                        assert!(
                            archive == expected,
                            "len {len} level {level} compressors {num_compressors} write size \
                             {write_size}",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_decodes_with_parallel_and_stream_readers() {
        let data = test_data(25 * TEST_FRAME_SIZE as usize + 4321);
        let archive = compress(&data, TEST_FRAME_SIZE);

        let mut decoded = Vec::new();
        ParallelZstdReader::new(BufReader::new(Cursor::new(&archive)), NUM_DECODERS)
            .unwrap()
            .read_to_end(&mut decoded)
            .unwrap();
        assert!(decoded == data);

        let mut decoded = Vec::new();
        zstd::stream::Decoder::new(Cursor::new(&archive))
            .unwrap()
            .read_to_end(&mut decoded)
            .unwrap();
        assert!(decoded == data);
    }

    /// Output that accepts `ok_writes` writes, then fails each one, either with an error or with a
    /// short write of zero bytes. Counts the writes it was asked to do after the first failure.
    struct FailingWriter {
        ok_writes: usize,
        short_write: bool,
        written: Vec<u8>,
        writes_after_failure: usize,
    }

    impl Write for FailingWriter {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if self.ok_writes == 0 {
                self.writes_after_failure += 1;
                if self.short_write {
                    return Ok(0);
                }
                return Err(io::Error::other("injected failure"));
            }
            self.ok_writes -= 1;
            self.written.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_failing_output_returns_error_and_writes_nothing_after() {
        let data = test_data(20 * TEST_FRAME_SIZE as usize);
        let expected = serial_reference(&data, 1, TEST_FRAME_SIZE);
        for short_write in [false, true] {
            for ok_writes in [0, 1, 5] {
                let output = FailingWriter {
                    ok_writes,
                    short_write,
                    written: Vec::new(),
                    writes_after_failure: 0,
                };
                let mut writer =
                    MultiFrameZstdWriter::new(output, 1, TEST_FRAME_SIZE, compressors(2)).unwrap();
                let first_error = data
                    .chunks(1000)
                    .find_map(|piece| writer.write_all(piece).err())
                    .or_else(|| writer.flush().err())
                    .expect("the output failure is returned");
                if short_write {
                    assert_eq!(first_error.kind(), io::ErrorKind::WriteZero);
                }
                // Every later call fails without writing another frame.
                assert!(writer.write(&data[..10]).is_err());
                assert!(writer.flush().is_err());
                let Err(_) = writer.finish() else {
                    panic!("finish succeeded after a failure");
                };
            }
        }
        // The frames written before the failure are the leading frames of the serial output.
        let output = FailingWriter {
            ok_writes: 5,
            short_write: false,
            written: Vec::new(),
            writes_after_failure: 0,
        };
        let mut writer =
            MultiFrameZstdWriter::new(output, 1, TEST_FRAME_SIZE, compressors(2)).unwrap();
        let _ = writer.write_all(&data); // Expected to fail; the output is checked below.
        let _ = writer.flush(); // Expected to fail as well.
        assert!(writer.inner.written.len() < expected.len());
        assert!(expected.starts_with(&writer.inner.written));
        assert_eq!(writer.inner.writes_after_failure, 1);
    }

    #[test]
    fn test_drop_with_frames_in_flight_does_not_hang() {
        let (done_sender, done_receiver) = mpsc::channel();
        thread::spawn(move || {
            let data = test_data(30 * TEST_FRAME_SIZE as usize + 1);
            for num_compressors in [1, 4] {
                let mut writer = MultiFrameZstdWriter::new(
                    Vec::new(),
                    1,
                    TEST_FRAME_SIZE,
                    compressors(num_compressors),
                )
                .unwrap();
                writer.write_all(&data).unwrap();
                drop(writer);
            }
            done_sender.send(()).unwrap();
        });
        done_receiver
            .recv_timeout(Duration::from_secs(60))
            .expect("dropping the writer should not hang");
    }

    #[test]
    fn test_output_need_not_be_send() {
        /// An output that can't cross threads, since `Rc` isn't `Send`.
        struct LocalWriter {
            _not_send: Rc<()>,
            archive: Vec<u8>,
        }

        impl Write for LocalWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                self.archive.write(data)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let data = test_data(3 * TEST_FRAME_SIZE as usize);
        let output = LocalWriter {
            _not_send: Rc::new(()),
            archive: Vec::new(),
        };
        let mut writer =
            MultiFrameZstdWriter::new(output, 1, TEST_FRAME_SIZE, compressors(2)).unwrap();
        writer.write_all(&data).unwrap();
        let archive = writer.finish().unwrap().archive;
        assert_eq!(archive, serial_reference(&data, 1, TEST_FRAME_SIZE));
    }
}
