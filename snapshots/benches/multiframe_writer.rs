//! Streams a directory of account storage files through `MultiFrameZstdWriter` as tar entries, the
//! way `archive_snapshot` does, and reports where the wall time goes.
//!
//! The input must be real account data, since compression speed depends on the content:
//!
//! ```text
//! AGAVE_BENCH_ACCOUNTS_DIR=<dir> AGAVE_BENCH_OUTPUT=<file|sink> AGAVE_BENCH_COMPRESSORS=<n> \
//!     cargo bench -p agave-snapshots --bench multiframe_writer
//! ```
//!
//! It prints one line of `key=value` figures, all times in seconds of wall time:
//! - `read_s`: reading the storage files
//! - `writer_s`: inside the writer's `write_all` and `finish`
//! - `inner_s`: inside the output's `write` and `flush`, part of `writer_s`
#![allow(clippy::arithmetic_side_effects)]
use {
    agave_fs::{buffered_writer::large_file_buf_writer, io_setup::IoSetupState},
    agave_snapshots::{MultiFrameZstdWriter, ZSTD_FRAME_SIZE, ZstdConfig},
    std::{
        env,
        fs::{self, File},
        io::{self, Read, Write},
        num::NonZeroUsize,
        path::{Path, PathBuf},
        time::{Duration, Instant},
    },
};

/// Bytes read from a storage file per step. Large enough that the per-call cost is negligible next
/// to the copy, as with the 64 MiB-class buffers of `archive_snapshot`.
const READ_CHUNK_SIZE: usize = 8 * 1024 * 1024;
const TAR_BLOCK_SIZE: usize = 512;

fn main() -> io::Result<()> {
    // `cargo bench` passes `--bench`; there are no other arguments.
    let accounts_dir = PathBuf::from(env_var("AGAVE_BENCH_ACCOUNTS_DIR")?);
    let output = env_var("AGAVE_BENCH_OUTPUT")?;
    let num_compressors = env_var("AGAVE_BENCH_COMPRESSORS")?
        .parse::<NonZeroUsize>()
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    let input_paths = sorted_files(&accounts_dir)?;

    let start = Instant::now();
    let figures = if output == "sink" {
        archive(&input_paths, io::sink(), num_compressors)?
    } else {
        archive(
            &input_paths,
            large_file_buf_writer(&output, &IoSetupState::default())?,
            num_compressors,
        )?
    };
    let wall = start.elapsed();

    let Figures {
        uncompressed_bytes,
        compressed_bytes,
        read,
        writer,
        inner,
    } = figures;
    println!(
        "compressors={num_compressors} files={} uncompressed_bytes={uncompressed_bytes} \
         compressed_bytes={compressed_bytes} wall_s={:.3} mb_per_s={:.1} read_s={:.3} \
         writer_s={:.3} inner_s={:.3}",
        input_paths.len(),
        wall.as_secs_f64(),
        uncompressed_bytes as f64 / 1e6 / wall.as_secs_f64(),
        read.as_secs_f64(),
        writer.as_secs_f64(),
        inner.as_secs_f64(),
    );
    Ok(())
}

struct Figures {
    uncompressed_bytes: u64,
    compressed_bytes: u64,
    read: Duration,
    writer: Duration,
    inner: Duration,
}

fn archive(
    input_paths: &[PathBuf],
    output: impl Write,
    num_compressors: NonZeroUsize,
) -> io::Result<Figures> {
    let output = TimedWriter {
        inner: output,
        busy: Duration::ZERO,
        bytes: 0,
    };
    let level = ZstdConfig::default().compression_level;
    let mut writer = MultiFrameZstdWriter::new(output, level, ZSTD_FRAME_SIZE, num_compressors)?;
    let mut chunk = vec![0; READ_CHUNK_SIZE];
    let mut read = Duration::ZERO;
    let mut writer_busy = Duration::ZERO;
    let mut uncompressed_bytes = 0u64;

    let mut timed_write = |writer: &mut MultiFrameZstdWriter<_>, bytes: &[u8]| {
        let start = Instant::now();
        let result = writer.write_all(bytes);
        writer_busy += start.elapsed();
        uncompressed_bytes += bytes.len() as u64;
        result
    };

    for path in input_paths {
        let mut file = File::open(path)?;
        let size = file.metadata()?.len();
        let mut header = tar::Header::new_gnu();
        header.set_path(Path::new("accounts").join(path.file_name().expect("a file name")))?;
        header.set_size(size);
        header.set_cksum();
        timed_write(&mut writer, header.as_bytes())?;

        let mut remaining = size;
        while remaining > 0 {
            let start = Instant::now();
            let len = file.read(&mut chunk)?;
            read += start.elapsed();
            if len == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let len = len.min(remaining as usize);
            timed_write(&mut writer, &chunk[..len])?;
            remaining -= len as u64;
        }
        let padding = (size as usize).next_multiple_of(TAR_BLOCK_SIZE) - size as usize;
        timed_write(&mut writer, &[0; TAR_BLOCK_SIZE][..padding])?;
    }
    // The two zero blocks that end a tar archive.
    timed_write(&mut writer, &[0; 2 * TAR_BLOCK_SIZE])?;

    let start = Instant::now();
    let mut output = writer.finish()?;
    output.flush()?;
    writer_busy += start.elapsed();

    Ok(Figures {
        uncompressed_bytes,
        compressed_bytes: output.bytes,
        read,
        writer: writer_busy,
        inner: output.busy,
    })
}

fn env_var(name: &str) -> io::Result<String> {
    env::var(name)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, format!("{name}: {err}")))
}

fn sorted_files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            paths.push(entry.path());
        }
    }
    paths.sort();
    Ok(paths)
}

/// Counts the time spent writing to the output and the bytes written.
struct TimedWriter<W> {
    inner: W,
    busy: Duration,
    bytes: u64,
}

impl<W: Write> Write for TimedWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let start = Instant::now();
        let result = self.inner.write(data);
        self.busy += start.elapsed();
        if let Ok(len) = result {
            self.bytes += len as u64;
        }
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        let start = Instant::now();
        let result = self.inner.flush();
        self.busy += start.elapsed();
        result
    }
}
