//! Opt-in local `.ditl` v1 spatial-tile LRU cache (`L7b`).
//!
//! Each cached statistical layer lives in a single content-addressed `.ditl`
//! file containing:
//! - 64-byte little-endian header with `header_crc32c`
//! - 16-byte-per-tile directory (`offset: u64, comp_len: u32, tile_crc32c: u32`)
//!   covered by `dir_crc32c`
//! - `128x128` tiles encoded with `shuf_zstd1` (`codec_id = 2`): 4-byte float
//!   byte-plane shuffle followed by Zstd level 1 over raw pre-`scale_offset`
//!   little-endian `f32` samples.
//!
//! Reads use lock-free `pread` (`FileExt::read_exact_at`, zero `mmap` / zero
//! `SIGBUS`). Any magic, geometry, length, CRC32C, or decode mismatch unlinks
//! the bad file and falls back to a remote fetch. Writes stream one `<=128`-row
//! band at a time into `<cache_dir>/.tmp/<hex>.<pid>.<tid>.<seq>.ditl.tmp` and
//! atomically rename only after full upstream EOF validation.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aws_lc_rs::digest::{digest, SHA256};
use icechunk::format::manifest::Checksum;

use crate::blocks::GridShape;
use crate::cache::CacheStatsSnapshot;
use crate::reader::StatisticalPoint;
use crate::statistic::Layer;

pub const DITL_MAGIC: [u8; 8] = *b"DITL\x01\x00\x00\x00";
pub const DITL_HEADER_BYTES: usize = 64;
pub const DITL_DIR_ENTRY_BYTES: usize = 16;
pub const TILE_SIZE: usize = 128;
pub const CODEC_SHUF_ZSTD1: u8 = 2;
pub const FLAGS_RAW_F32_LE: u8 = 0;

const STALE_TMP_AGE: Duration = Duration::from_secs(60);
const TOUCH_INTERVAL: Duration = Duration::from_secs(60);
static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Runtime-scoped hit/miss/eviction counters for the local tile cache.
#[derive(Debug, Default)]
pub struct TileCacheCounters {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub evictions: AtomicU64,
}

impl TileCacheCounters {
    pub fn reset(&self) {
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.evictions.store(0, Ordering::Relaxed);
    }
}

/// Per-execution opt-in tile cache configuration.
#[derive(Clone, Debug)]
pub struct TileCache {
    dir: PathBuf,
    max_bytes: u64,
    counters: Arc<TileCacheCounters>,
}

impl TileCache {
    pub fn new(
        dir: PathBuf,
        max_bytes: u64,
        counters: Arc<TileCacheCounters>,
    ) -> Result<Option<Self>, String> {
        if dir.as_os_str().is_empty() || max_bytes == 0 {
            return Ok(None);
        }
        validate_cache_dir(&dir)?;
        Ok(Some(Self {
            dir,
            max_bytes,
            counters,
        }))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn counters(&self) -> &Arc<TileCacheCounters> {
        &self.counters
    }

    /// Compute the 32-byte `.ditl` key for a WN3 virtual chunk.
    pub fn key_for_virtual(
        url: &str,
        range: &Range<u64>,
        checksum: Option<&Checksum>,
    ) -> [u8; 32] {
        let mut buf = Vec::with_capacity(url.len() + 96);
        buf.extend_from_slice(b"duckice-ditl-v1\0");
        buf.extend_from_slice(url.as_bytes());
        buf.push(0);
        match checksum {
            Some(Checksum::ETag(etag)) => {
                buf.extend_from_slice(b"etag:");
                buf.extend_from_slice(etag.0.as_bytes());
            }
            Some(Checksum::LastModified(ts)) => {
                buf.extend_from_slice(b"lm:");
                buf.extend_from_slice(&ts.0.to_le_bytes());
            }
            None => buf.extend_from_slice(b"none"),
        }
        buf.push(0);
        buf.extend_from_slice(&range.start.to_le_bytes());
        buf.extend_from_slice(&range.end.to_le_bytes());
        let d = digest(&SHA256, &buf);
        d.as_ref().try_into().expect("SHA-256 is 32 bytes")
    }

    /// Compute the 32-byte `.ditl` key for a snapshot-pinned native chunk.
    pub fn key_for_native(
        repo_uri: &str,
        snapshot_id: &str,
        var_name: &str,
        init: u64,
        stat: u64,
        lead: u64,
        length: u64,
    ) -> [u8; 32] {
        let mut buf = Vec::with_capacity(repo_uri.len() + snapshot_id.len() + var_name.len() + 80);
        buf.extend_from_slice(b"duckice-ditl-v1-native\0");
        buf.extend_from_slice(repo_uri.as_bytes());
        buf.push(0);
        buf.extend_from_slice(snapshot_id.as_bytes());
        buf.push(0);
        buf.extend_from_slice(var_name.as_bytes());
        buf.push(0);
        buf.extend_from_slice(&init.to_le_bytes());
        buf.extend_from_slice(&stat.to_le_bytes());
        buf.extend_from_slice(&lead.to_le_bytes());
        buf.extend_from_slice(&length.to_le_bytes());
        let d = digest(&SHA256, &buf);
        d.as_ref().try_into().expect("SHA-256 is 32 bytes")
    }

    pub fn final_path(&self, key: &[u8; 32]) -> PathBuf {
        let hex = hex_encode(key);
        self.dir.join(&hex[..2]).join(format!("{hex}.ditl"))
    }

    /// Read requested points (sorted by source `byte_offset`) from `.ditl`.
    /// Returns `None` on miss or after self-healing a corrupt file.
    pub(crate) fn read_layer(
        &self,
        key: &[u8; 32],
        shape: GridShape,
        layer: Layer,
        points: &[StatisticalPoint],
    ) -> Option<Vec<f32>> {
        let path = self.final_path(key);
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(_) => {
                self.counters.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };
        match read_ditl_file(&file, shape, layer, points) {
            Ok(samples) => {
                self.counters.hits.fetch_add(1, Ordering::Relaxed);
                maybe_touch_mtime(&file);
                Some(samples)
            }
            Err(_) => {
                let _ = fs::remove_file(&path);
                self.counters.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Staging buffer size for one streaming band (`<= 3.52 MiB` on 0.05 deg).
    pub fn band_buffer_bytes(shape: GridShape) -> u64 {
        let band_rows = shape.latitude.min(TILE_SIZE as u64);
        band_rows.saturating_mul(shape.longitude).saturating_mul(4)
    }

    /// Create a streaming band writer targeting `<dir>/.tmp/<hex>.<pid>.<tid>.<seq>.ditl.tmp`.
    /// Returns `Ok(None)` if the estimated grid exceeds `max_bytes`.
    pub fn begin_write(&self, key: &[u8; 32], shape: GridShape) -> io::Result<Option<TileBandWriter>> {
        let grid_h = usize::try_from(shape.latitude)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "grid_h overflow"))?;
        let grid_w = usize::try_from(shape.longitude)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "grid_w overflow"))?;
        if grid_h == 0 || grid_w == 0 {
            return Ok(None);
        }
        let tiles_y = grid_h.div_ceil(TILE_SIZE);
        let tiles_x = grid_w.div_ceil(TILE_SIZE);
        let tile_count = tiles_y
            .checked_mul(tiles_x)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "tile_count overflow"))?;
        let data_offset = (DITL_HEADER_BYTES + tile_count * DITL_DIR_ENTRY_BYTES) as u64;
        if data_offset >= self.max_bytes {
            return Ok(None);
        }

        let hex = hex_encode(key);
        let tmp_dir = self.dir.join(".tmp");
        let shard_dir = self.dir.join(&hex[..2]);
        fs::create_dir_all(&tmp_dir)?;
        fs::create_dir_all(&shard_dir)?;

        let pid = std::process::id();
        let tid = current_tid();
        let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = tmp_dir.join(format!("{hex}.{pid}.{tid}.{seq}.ditl.tmp"));
        let final_path = shard_dir.join(format!("{hex}.ditl"));

        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .read(true)
            .open(&tmp_path)?;
        file.seek(SeekFrom::Start(data_offset))?;

        let band_rows = grid_h.min(TILE_SIZE);
        let row_bytes = grid_w * 4;
        Ok(Some(TileBandWriter {
            cache: self.clone(),
            tmp_path,
            final_path,
            file: Some(file),
            grid_h,
            grid_w,
            tiles_x,
            tile_count,
            data_offset,
            write_cursor: data_offset,
            dir_entries: vec![DirEntry::default(); tile_count],
            band_buf: Vec::with_capacity(band_rows * row_bytes),
            row_bytes,
            rows_flushed: 0,
            band_index: 0,
            scratch_raw: Vec::new(),
            scratch_shuf: Vec::new(),
            committed: false,
            failed: false,
        }))
    }
}

pub fn validate_cache_dir(dir: &Path) -> Result<(), String> {
    if dir.as_os_str().to_string_lossy().contains('\0') {
        return Err("duckice_cache_dir must not contain NUL bytes".to_owned());
    }
    if dir.exists() && !dir.is_dir() {
        return Err(format!(
            "duckice_cache_dir '{}' exists and is not a directory",
            dir.display()
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
struct DirEntry {
    offset: u64,
    comp_len: u32,
    tile_crc32c: u32,
}

pub struct TileBandWriter {
    cache: TileCache,
    tmp_path: PathBuf,
    final_path: PathBuf,
    file: Option<File>,
    grid_h: usize,
    grid_w: usize,
    tiles_x: usize,
    tile_count: usize,
    data_offset: u64,
    write_cursor: u64,
    dir_entries: Vec<DirEntry>,
    band_buf: Vec<u8>,
    row_bytes: usize,
    rows_flushed: usize,
    band_index: usize,
    scratch_raw: Vec<u8>,
    scratch_shuf: Vec<u8>,
    committed: bool,
    failed: bool,
}

impl TileBandWriter {
    /// Push complete raw pre-`scale_offset` little-endian `f32` bytes (multiple of 4).
    pub fn push_raw_bytes(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("tile writer previously failed"));
        }
        let full_band_bytes = TILE_SIZE * self.row_bytes;
        while !bytes.is_empty() {
            let need = full_band_bytes - self.band_buf.len();
            let take = bytes.len().min(need);
            self.band_buf.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.band_buf.len() == full_band_bytes {
                if let Err(err) = self.flush_band(TILE_SIZE) {
                    self.failed = true;
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    fn flush_band(&mut self, band_rows: usize) -> io::Result<()> {
        if band_rows == 0 {
            return Ok(());
        }
        let expected_bytes = band_rows * self.row_bytes;
        if self.band_buf.len() != expected_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete tile band payload",
            ));
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("tile writer already closed"))?;
        let ty = self.band_index;
        for tx in 0..self.tiles_x {
            let x0 = tx * TILE_SIZE;
            let tw = (self.grid_w - x0).min(TILE_SIZE);
            let raw_len = band_rows * tw * 4;
            self.scratch_raw.clear();
            self.scratch_raw.reserve(raw_len);
            for r in 0..band_rows {
                let row_start = r * self.row_bytes + x0 * 4;
                self.scratch_raw
                    .extend_from_slice(&self.band_buf[row_start..row_start + tw * 4]);
            }
            self.scratch_shuf.resize(raw_len, 0);
            shuffle_f32_le(&self.scratch_raw, &mut self.scratch_shuf);
            let comp = zstd::bulk::compress(&self.scratch_shuf, 1)
                .map_err(|e| io::Error::other(format!("tile zstd compress failed: {e}")))?;
            let comp_len = u32::try_from(comp.len())
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "tile too large"))?;
            let tile_crc = crc32c::crc32c(&comp);
            file.write_all(&comp)?;
            self.dir_entries[ty * self.tiles_x + tx] = DirEntry {
                offset: self.write_cursor,
                comp_len,
                tile_crc32c: tile_crc,
            };
            self.write_cursor = self
                .write_cursor
                .checked_add(comp.len() as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "ditl offset overflow"))?;
        }
        self.band_buf.clear();
        self.rows_flushed += band_rows;
        self.band_index += 1;
        Ok(())
    }

    /// Finalize header/directory with CRC32C, fsync, atomically rename, and run
    /// bounded LRU eviction if total cache bytes exceed `max_bytes`.
    pub fn commit(mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("tile writer previously failed"));
        }
        let remaining_bytes = self.band_buf.len();
        if remaining_bytes != 0 {
            if remaining_bytes % self.row_bytes != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unaligned trailing bytes in tile cache writer",
                ));
            }
            let rem_rows = remaining_bytes / self.row_bytes;
            self.flush_band(rem_rows)?;
        }
        if self.rows_flushed != self.grid_h {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "tile cache row count mismatch",
            ));
        }
        let file_size = self.write_cursor;
        if file_size > self.cache.max_bytes {
            return Ok(()); // Drop unlinks tmp without exceeding cache cap.
        }

        let mut dir_bytes = Vec::with_capacity(self.tile_count * DITL_DIR_ENTRY_BYTES);
        for entry in &self.dir_entries {
            dir_bytes.extend_from_slice(&entry.offset.to_le_bytes());
            dir_bytes.extend_from_slice(&entry.comp_len.to_le_bytes());
            dir_bytes.extend_from_slice(&entry.tile_crc32c.to_le_bytes());
        }
        let dir_crc = crc32c::crc32c(&dir_bytes);

        let mut header = [0u8; DITL_HEADER_BYTES];
        header[0..8].copy_from_slice(&DITL_MAGIC);
        header[8..10].copy_from_slice(&(TILE_SIZE as u16).to_le_bytes());
        header[10..12].copy_from_slice(&(TILE_SIZE as u16).to_le_bytes());
        header[12..16].copy_from_slice(&(self.grid_h as u32).to_le_bytes());
        header[16..20].copy_from_slice(&(self.grid_w as u32).to_le_bytes());
        header[20] = CODEC_SHUF_ZSTD1;
        header[21] = FLAGS_RAW_F32_LE;
        // 22..24 reserved = 0
        header[24..28].copy_from_slice(&(self.tile_count as u32).to_le_bytes());
        header[28..32].copy_from_slice(&dir_crc.to_le_bytes());
        header[32..40].copy_from_slice(&self.data_offset.to_le_bytes());
        header[40..48].copy_from_slice(&file_size.to_le_bytes());
        let header_crc = crc32c::crc32c(&header[0..48]);
        header[48..52].copy_from_slice(&header_crc.to_le_bytes());
        // 52..64 reserved = 0

        let mut file = self
            .file
            .take()
            .ok_or_else(|| io::Error::other("tile writer already closed"))?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header)?;
        file.write_all(&dir_bytes)?;
        file.sync_data()?;
        drop(file);

        fs::rename(&self.tmp_path, &self.final_path)?;
        self.committed = true;

        let _ = evict_if_needed(&self.cache.dir, self.cache.max_bytes, &self.cache.counters);
        Ok(())
    }
}

impl Drop for TileBandWriter {
    fn drop(&mut self) {
        self.file.take();
        if !self.committed {
            let _ = fs::remove_file(&self.tmp_path);
        }
    }
}

fn read_ditl_file(
    file: &File,
    shape: GridShape,
    layer: Layer,
    points: &[StatisticalPoint],
) -> io::Result<Vec<f32>> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "corrupt ditl cache file");
    let actual_len = file.metadata()?.len();
    if actual_len < DITL_HEADER_BYTES as u64 {
        return Err(invalid());
    }
    let mut header = [0u8; DITL_HEADER_BYTES];
    file.read_exact_at(&mut header, 0)?;
    if header[0..8] != DITL_MAGIC {
        return Err(invalid());
    }
    let expected_hdr_crc = u32::from_le_bytes(header[48..52].try_into().unwrap());
    if crc32c::crc32c(&header[0..48]) != expected_hdr_crc {
        return Err(invalid());
    }
    let tile_h = u16::from_le_bytes(header[8..10].try_into().unwrap()) as usize;
    let tile_w = u16::from_le_bytes(header[10..12].try_into().unwrap()) as usize;
    let grid_h = u32::from_le_bytes(header[12..16].try_into().unwrap()) as u64;
    let grid_w = u32::from_le_bytes(header[16..20].try_into().unwrap()) as u64;
    let codec_id = header[20];
    let flags = header[21];
    let tile_count = u32::from_le_bytes(header[24..28].try_into().unwrap()) as usize;
    let dir_crc = u32::from_le_bytes(header[28..32].try_into().unwrap());
    let data_offset = u64::from_le_bytes(header[32..40].try_into().unwrap());
    let file_size = u64::from_le_bytes(header[40..48].try_into().unwrap());

    if tile_h != TILE_SIZE
        || tile_w != TILE_SIZE
        || grid_h != shape.latitude
        || grid_w != shape.longitude
        || codec_id != CODEC_SHUF_ZSTD1
        || flags != FLAGS_RAW_F32_LE
        || file_size != actual_len
    {
        return Err(invalid());
    }
    let gh = grid_h as usize;
    let gw = grid_w as usize;
    let tiles_y = gh.div_ceil(TILE_SIZE);
    let tiles_x = gw.div_ceil(TILE_SIZE);
    if tiles_y.checked_mul(tiles_x) != Some(tile_count) {
        return Err(invalid());
    }
    let expected_data_offset = (DITL_HEADER_BYTES + tile_count * DITL_DIR_ENTRY_BYTES) as u64;
    if data_offset != expected_data_offset || data_offset > file_size {
        return Err(invalid());
    }

    if points.is_empty() {
        // Still validate directory checksum on empty selection so corruption self-heals.
        let mut dir_bytes = vec![0u8; tile_count * DITL_DIR_ENTRY_BYTES];
        file.read_exact_at(&mut dir_bytes, DITL_HEADER_BYTES as u64)?;
        if crc32c::crc32c(&dir_bytes) != dir_crc {
            return Err(invalid());
        }
        return Ok(Vec::new());
    }

    let mut dir_bytes = vec![0u8; tile_count * DITL_DIR_ENTRY_BYTES];
    file.read_exact_at(&mut dir_bytes, DITL_HEADER_BYTES as u64)?;
    if crc32c::crc32c(&dir_bytes) != dir_crc {
        return Err(invalid());
    }

    let mut out = vec![0.0f32; points.len()];
    let mut groups: std::collections::BTreeMap<usize, Vec<(usize, usize, usize)>> =
        std::collections::BTreeMap::new();
    for (pt_idx, pt) in points.iter().enumerate() {
        let cell = pt.byte_offset / 4;
        let y = cell / gw;
        let x = cell % gw;
        if y >= gh || x >= gw {
            return Err(invalid());
        }
        let tile_idx = (y / TILE_SIZE) * tiles_x + (x / TILE_SIZE);
        groups
            .entry(tile_idx)
            .or_default()
            .push((pt_idx, y % TILE_SIZE, x % TILE_SIZE));
    }

    let mut comp_buf = Vec::new();
    let mut raw_buf = Vec::new();
    for (tile_idx, members) in groups {
        let entry_off = tile_idx * DITL_DIR_ENTRY_BYTES;
        let offset = u64::from_le_bytes(dir_bytes[entry_off..entry_off + 8].try_into().unwrap());
        let comp_len =
            u32::from_le_bytes(dir_bytes[entry_off + 8..entry_off + 12].try_into().unwrap());
        let expected_crc =
            u32::from_le_bytes(dir_bytes[entry_off + 12..entry_off + 16].try_into().unwrap());
        let end = offset.checked_add(comp_len as u64).ok_or_else(invalid)?;
        if comp_len == 0 || offset < data_offset || end > file_size {
            return Err(invalid());
        }
        comp_buf.resize(comp_len as usize, 0);
        file.read_exact_at(&mut comp_buf, offset)?;
        if crc32c::crc32c(&comp_buf) != expected_crc {
            return Err(invalid());
        }
        let ty = tile_idx / tiles_x;
        let tx = tile_idx % tiles_x;
        let th = (gh - ty * TILE_SIZE).min(TILE_SIZE);
        let tw = (gw - tx * TILE_SIZE).min(TILE_SIZE);
        let raw_len = th * tw * 4;
        let shuf = zstd::bulk::decompress(&comp_buf, raw_len).map_err(|_| invalid())?;
        if shuf.len() != raw_len {
            return Err(invalid());
        }
        raw_buf.resize(raw_len, 0);
        unshuffle_f32_le(&shuf, &mut raw_buf);
        for (pt_idx, ly, lx) in members {
            let off = (ly * tw + lx) * 4;
            let raw = f32::from_le_bytes(raw_buf[off..off + 4].try_into().unwrap());
            out[pt_idx] = if layer.scale == 1.0 && layer.offset == 0.0 {
                raw
            } else if layer.scale == 1.0 {
                raw + layer.offset
            } else {
                raw / layer.scale + layer.offset
            };
        }
    }
    Ok(out)
}

fn shuffle_f32_le(src: &[u8], dst: &mut [u8]) {
    let n = src.len() / 4;
    let (p0, rest) = dst.split_at_mut(n);
    let (p1, rest) = rest.split_at_mut(n);
    let (p2, p3) = rest.split_at_mut(n);
    for (i, chunk) in src.chunks_exact(4).enumerate() {
        p0[i] = chunk[0];
        p1[i] = chunk[1];
        p2[i] = chunk[2];
        p3[i] = chunk[3];
    }
}

fn unshuffle_f32_le(src: &[u8], dst: &mut [u8]) {
    let n = src.len() / 4;
    let (p0, rest) = src.split_at(n);
    let (p1, rest) = rest.split_at(n);
    let (p2, p3) = rest.split_at(n);
    for (i, chunk) in dst.chunks_exact_mut(4).enumerate() {
        chunk[0] = p0[i];
        chunk[1] = p1[i];
        chunk[2] = p2[i];
        chunk[3] = p3[i];
    }
}

fn maybe_touch_mtime(file: &File) {
    let Ok(meta) = file.metadata() else {
        return;
    };
    let Ok(modified) = meta.modified() else {
        return;
    };
    let Ok(age) = SystemTime::now().duration_since(modified) else {
        return;
    };
    if age <= TOUCH_INTERVAL {
        return;
    }
    let times = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_NOW,
        },
    ];
    // SAFETY: valid open fd and 2-element timespec array.
    unsafe {
        libc::futimens(file.as_raw_fd(), times.as_ptr());
    }
}

struct FlockGuard(File);

impl FlockGuard {
    fn acquire(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let lock_path = dir.join(".evict.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)?;
        // SAFETY: valid open fd passed to flock.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(file))
    }
}

impl Drop for FlockGuard {
    fn drop(&mut self) {
        // SAFETY: valid open fd holding LOCK_EX.
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

fn collect_ditl_files(dir: &Path) -> Vec<(PathBuf, u64, SystemTime)> {
    let mut files = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_file() && path.extension().and_then(|s| s.to_str()) == Some("ditl") {
            if let Ok(meta) = entry.metadata() {
                files.push((
                    path,
                    meta.len(),
                    meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                ));
            }
        } else if ft.is_dir() && entry.file_name() != ".tmp" {
            let Ok(sub) = fs::read_dir(&path) else {
                continue;
            };
            for sub_entry in sub.flatten() {
                let sp = sub_entry.path();
                if sp.extension().and_then(|s| s.to_str()) == Some("ditl") {
                    if let Ok(meta) = sub_entry.metadata() {
                        if meta.is_file() {
                            files.push((
                                sp,
                                meta.len(),
                                meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                            ));
                        }
                    }
                }
            }
        }
    }
    files
}

fn reap_stale_tmp(dir: &Path) {
    let tmp_dir = dir.join(".tmp");
    let Ok(entries) = fs::read_dir(&tmp_dir) else {
        return;
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Ok(modified) = meta.modified() else {
            continue;
        };
        if now.duration_since(modified).is_ok_and(|age| age >= STALE_TMP_AGE) {
            let _ = fs::remove_file(path);
        }
    }
}

/// Evict oldest `.ditl` files under an advisory cross-process `flock(LOCK_EX)`
/// until total bytes fall to `<= 90%` of `max_bytes` when `total > max_bytes`.
pub fn evict_if_needed(dir: &Path, max_bytes: u64, counters: &TileCacheCounters) -> io::Result<()> {
    let _guard = FlockGuard::acquire(dir)?;
    reap_stale_tmp(dir);
    let mut files = collect_ditl_files(dir);
    let mut total: u64 = files.iter().map(|(_, len, _)| *len).sum();
    if total <= max_bytes {
        return Ok(());
    }
    let target = max_bytes.saturating_mul(9) / 10;
    files.sort_by_key(|(_, _, mtime)| *mtime);
    for (path, len, _) in files {
        if total <= target {
            break;
        }
        if fs::remove_file(path).is_ok() {
            total = total.saturating_sub(len);
            counters.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }
    Ok(())
}

/// Remove all `.ditl` files and stale (age >= 60 s) `.tmp` files under `dir`.
pub fn clear_cache_dir(dir: &Path, counters: &TileCacheCounters) -> Result<(), String> {
    if dir.as_os_str().is_empty() {
        counters.reset();
        return Ok(());
    }
    validate_cache_dir(dir)?;
    if !dir.exists() {
        counters.reset();
        return Ok(());
    }
    let _guard = FlockGuard::acquire(dir)
        .map_err(|e| format!("locking tile cache directory failed: {e}"))?;
    for (path, _, _) in collect_ditl_files(dir) {
        let _ = fs::remove_file(path);
    }
    reap_stale_tmp(dir);
    counters.reset();
    Ok(())
}

/// Return live snapshot of local tile cache occupancy and counters.
pub fn stats_for_dir(
    dir: &Path,
    max_bytes: u64,
    counters: &TileCacheCounters,
) -> Result<CacheStatsSnapshot, String> {
    if dir.as_os_str().is_empty() {
        return Ok(CacheStatsSnapshot {
            entries: 0,
            bytes: 0,
            max_bytes: 0,
            hits: counters.hits.load(Ordering::Relaxed),
            misses: counters.misses.load(Ordering::Relaxed),
            evictions: counters.evictions.load(Ordering::Relaxed),
        });
    }
    validate_cache_dir(dir)?;
    let (entries, bytes) = if dir.exists() {
        let files = collect_ditl_files(dir);
        (
            files.len() as u64,
            files.iter().map(|(_, len, _)| *len).sum(),
        )
    } else {
        (0, 0)
    };
    Ok(CacheStatsSnapshot {
        entries,
        bytes,
        max_bytes,
        hits: counters.hits.load(Ordering::Relaxed),
        misses: counters.misses.load(Ordering::Relaxed),
        evictions: counters.evictions.load(Ordering::Relaxed),
    })
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

fn current_tid() -> u64 {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: syscall takes no pointer arguments.
        unsafe { libc::syscall(libc::SYS_gettid) as u64 }
    }
    #[cfg(not(target_os = "linux"))]
    {
        // SAFETY: pthread_self returns opaque handle convertible to u64.
        unsafe { libc::pthread_self() as u64 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ditl_roundtrip_shuffle_and_corruption_self_heal() {
        let dir = std::env::temp_dir().join(format!("duckice-ditl-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let counters = Arc::new(TileCacheCounters::default());
        let cache = TileCache::new(dir.clone(), 16 * 1024 * 1024, Arc::clone(&counters))
            .unwrap()
            .unwrap();
        let shape = GridShape::new(1, 1, 130, 260);
        let key = TileCache::key_for_virtual("https://example.test/c", &(0..10), None);
        let total = (shape.latitude * shape.longitude) as usize;
        let mut raw = Vec::with_capacity(total * 4);
        for i in 0..total {
            let v = if i % 17 == 0 { f32::NAN } else { (i as f32) * 0.25 - 10.0 };
            raw.extend_from_slice(&v.to_le_bytes());
        }
        let mut writer = cache.begin_write(&key, shape).unwrap().unwrap();
        // Feed in odd chunks matching streaming Zstd output.
        writer.push_raw_bytes(&raw[..777 * 4]).unwrap();
        writer.push_raw_bytes(&raw[777 * 4..]).unwrap();
        writer.commit().unwrap();

        let points = vec![
            StatisticalPoint { byte_offset: 0, row_start: 0, row_end: 1 },
            StatisticalPoint { byte_offset: 129 * 260 * 4 + 259 * 4, row_start: 1, row_end: 2 },
            StatisticalPoint { byte_offset: 17 * 4, row_start: 2, row_end: 3 },
        ];
        let mut sorted = points;
        sorted.sort_by_key(|p| p.byte_offset);
        let layer = Layer { scale: 2.0, offset: -10.0 };
        let got = cache.read_layer(&key, shape, layer, &sorted).unwrap();
        for (p, v) in sorted.iter().zip(got.iter()) {
            let r = f32::from_le_bytes(raw[p.byte_offset..p.byte_offset + 4].try_into().unwrap());
            let want = r / 2.0 - 10.0;
            if want.is_nan() {
                assert!(v.is_nan());
            } else {
                assert_eq!(v.to_bits(), want.to_bits());
            }
        }
        assert_eq!(counters.hits.load(Ordering::Relaxed), 1);

        // Tamper one byte -> self-heal unlinks bad file and returns None.
        let path = cache.final_path(&key);
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xAA;
        fs::write(&path, bytes).unwrap();
        assert!(cache.read_layer(&key, shape, layer, &sorted).is_none());
        assert!(!path.exists());
        assert_eq!(counters.misses.load(Ordering::Relaxed), 1);
        let _ = fs::remove_dir_all(&dir);
    }
}
