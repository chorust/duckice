//! Statistical forecasts store one global zstd frame per init/statistic/lead.
//! Decode in source order, keeping only requested points even across the x seam.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use icechunk::format::manifest::{Checksum, ChunkPayload};
use icechunk::format::{ChunkIndices, Path as IcechunkPath};
use icechunk::session::Session;
use serde::Deserialize;
use zarrs::array::{Array, ArrayMetadata, ArrayMetadataV3, FillValue};
use zarrs::storage::{AsyncReadableStorageTraits, StoreKey};
use zstd::zstd_safe::{DCtx, DParameter, InBuffer, OutBuffer, ResetDirective};

use crate::array::{decode_fill_value, open_coordinate, ArrayShape, LayoutError};
use crate::blocks::GridShape;
use crate::reader::{ReaderError, StatisticalPoint, MAX_DECODE_BUFFER_BYTES};
use crate::runtime::Execution;
use crate::session::{redact, SessionError};

#[cfg(test)]
pub(crate) async fn select<S: AsyncReadableStorageTraits + 'static>(
    store: Arc<S>,
    requested: &str,
) -> Result<(ArrayShape, u64), ReaderError> {
    let (shape, indices) = select_many(store, &[requested.to_owned()]).await?;
    Ok((shape, indices[0]))
}

pub(crate) async fn select_many<S: AsyncReadableStorageTraits + 'static>(
    store: Arc<S>,
    requested: &[String],
) -> Result<(ArrayShape, Vec<u64>), ReaderError> {
    if requested.is_empty() {
        return Err(
            LayoutError::new("statistic", "at least one statistic label is required").into(),
        );
    }
    let axis = open_coordinate(store, "statistic").await?;
    let mut seen = std::collections::HashSet::new();
    let mut positions = std::collections::HashMap::with_capacity(axis.shape.shape[0] as usize);
    let mut index = 0u64;
    for chunk in 0..axis.array.chunk_grid_shape()[0] {
        let labels: Vec<String> = axis
            .array
            .async_retrieve_chunk_if_exists(&[chunk])
            .await
            .map_err(|e| {
                SessionError::Transport(redact(&format!("reading statistic failed: {e}")))
            })?
            .ok_or_else(|| {
                LayoutError::new("statistic", format!("missing coordinate chunk {chunk}"))
            })?;
        // Ignore padding beyond the end of the coordinate axis.
        for label in labels
            .into_iter()
            .take((axis.shape.shape[0] - index) as usize)
        {
            if label.trim().is_empty() || !seen.insert(label.clone()) {
                return Err(
                    LayoutError::new("statistic", "labels must be non-blank and unique").into(),
                );
            }
            positions.insert(label, index);
            index += 1;
        }
    }
    let mut selected = Vec::with_capacity(requested.len());
    for label in requested {
        let Some(&idx) = positions.get(label) else {
            return Err(crate::coordinates::CoordinateError::from(
                crate::coordinates::SelectionError::StatisticNotFound,
            )
            .into());
        };
        selected.push(idx);
    }
    Ok((axis.shape, selected))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Layer {
    pub(crate) scale: f32,
    pub(crate) offset: f32,
}

impl Default for Layer {
    fn default() -> Self {
        Self {
            scale: 1.0,
            offset: 0.0,
        }
    }
}

// zarrs 0.23 does not implement Zarr's scale_offset codec. Validate and
// consume it here, then apply its inverse only to samples we actually need.
pub(crate) async fn open_layer<S: AsyncReadableStorageTraits + 'static>(
    store: Arc<S>,
    name: &str,
) -> Result<(Array<S>, Layer), ReaderError> {
    let key = StoreKey::new(format!("{name}/zarr.json"))
        .map_err(|e| LayoutError::new(name, e.to_string()))?;
    let bytes = store
        .get(&key)
        .await
        .map_err(|e| {
            SessionError::Transport(redact(&format!("reading {name} metadata failed: {e}")))
        })?
        .ok_or_else(|| LayoutError::new(name, "missing array metadata"))?;
    let mut meta: ArrayMetadataV3 =
        serde_json::from_slice(&bytes).map_err(|e| LayoutError::new(name, e.to_string()))?;
    if meta.chunk_grid.name() != "regular"
        || !meta.storage_transformers.is_empty()
        || meta
            .additional_fields
            .values()
            .any(|field| field.must_understand())
    {
        return Err(LayoutError::new(name, "unsupported statistical layer layout").into());
    }
    let mut layer = Layer::default();
    if meta
        .codecs
        .first()
        .is_some_and(|c| c.name() == "scale_offset")
    {
        let codec = meta.codecs.remove(0);
        layer = codec
            .to_typed_configuration()
            .map_err(|e| LayoutError::new(name, format!("invalid scale_offset: {e}")))?;
        if !layer.scale.is_finite() || layer.scale == 0.0 || !layer.offset.is_finite() {
            return Err(LayoutError::new(name, "invalid scale_offset").into());
        }
    }
    if !matches!(meta.codecs.as_slice(), [bytes, zstd] if bytes.name() == "bytes"
        && bytes.configuration().and_then(|config| config.get("endian")).and_then(|v| v.as_str()) == Some("little")
        && zstd.name() == "zstd")
    {
        return Err(LayoutError::new(name, "expected little-endian bytes + zstd").into());
    }
    let array = Array::new_with_metadata(store, &format!("/{name}"), ArrayMetadata::V3(meta))
        .map_err(|e| LayoutError::new(name, e.to_string()))?;
    Ok((array, layer))
}

const DEFAULT_WINDOW_LOG: u32 = 21; // 2 MiB matches STREAM_BUFFER_BYTES (3.5 MiB)
const WINDOW_LOG: u32 = 23; // 8 MiB hard cap once extra budget is reserved
pub(crate) const LARGE_WINDOW_EXTRA_BYTES: u64 = 6 * 1024 * 1024;
const SMALL_WINDOW_BYTES: u64 = 1 << DEFAULT_WINDOW_LOG;
const BUFFER_BYTES: usize = 128 * 1024;
/// Measured steady-state RAM per active streaming Zstd decoder (2.47 MiB
/// libzstd C VmRSS + ~0.97 MiB Rust buffers/DCtx for WN3 2 MiB window frames).
pub(crate) const STREAM_BUFFER_BYTES: u64 = 7 * 512 * 1024;

#[derive(Clone, Debug)]
pub(crate) enum LayerSource {
    Missing,
    Inline(Bytes),
    NativeRef {
        path: IcechunkPath,
        coords: ChunkIndices,
        length: u64,
    },
    Virtual {
        url: String,
        range: Range<u64>,
        checksum: Option<Checksum>,
    },
    #[cfg(test)]
    StoreFallback {
        key: StoreKey,
        length: u64,
    },
}

fn layer_bytes(shape: GridShape) -> Result<usize, ReaderError> {
    shape
        .latitude
        .checked_mul(shape.longitude)
        .and_then(|n| n.checked_mul(4))
        .filter(|&n| n <= MAX_DECODE_BUFFER_BYTES)
        .map(|n| n as usize)
        .ok_or_else(|| ReaderError::Budget("statistical layer exceeds decode budget".into()))
}

pub(crate) fn decode_scratch_bytes(_shape: GridShape, points: usize) -> Result<u64, ReaderError> {
    // Budget 3.5 MiB per active streaming decoder (covers libzstd 2 MiB C
    // window + Rust buffers), plus point output slice. Frames declaring larger
    // windows up to WINDOW_LOG (8 MiB) remain accepted by DCtx.
    Ok(STREAM_BUFFER_BYTES + (points as u64) * 4)
}

/// Resolve every lead's chunk payload with optional Tier 1 `CompactLayerTable`
/// caching keyed by `(repo_uri, snapshot_id, var_name, init, statistic)`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_layers_cached(
    session: &Session,
    repo_uri: &str,
    snapshot_id: &str,
    is_wn3: bool,
    var_name: &str,
    shape: GridShape,
    init: u64,
    statistic: u64,
    leads: &[u64],
    meta_cache: Option<&Arc<crate::cache::MetaCache>>,
    meta_cache_bytes: u64,
) -> Result<Vec<LayerSource>, ReaderError> {
    if leads.is_empty() {
        return Ok(Vec::new());
    }
    let Some(cache) = meta_cache.filter(|_| meta_cache_bytes > 0) else {
        return resolve_layers(session, is_wn3, var_name, shape, init, statistic, leads).await;
    };
    let key = crate::cache::Tier1Key::LayerTable {
        repo_uri: Arc::from(repo_uri.strip_suffix('/').unwrap_or(repo_uri)),
        snapshot_id: Arc::from(snapshot_id),
        variable: Arc::from(var_name),
        init_index: init,
        stat_index: statistic,
    };
    let existing = cache.get_layers(meta_cache_bytes, &key);
    let mut missing = Vec::new();
    if let Some(table) = &existing {
        for &lead in leads {
            if !table.entries.contains_key(&lead) {
                missing.push(lead);
            }
        }
    } else {
        missing.extend_from_slice(leads);
    }

    let make_path = || {
        IcechunkPath::try_from(format!("/{var_name}").as_str())
            .map_err(|e| LayoutError::new(var_name, e.to_string()))
    };
    let to_source = |lead: u64, entry: &crate::cache::CompactLayerRef| -> Result<LayerSource, ReaderError> {
        Ok(match entry {
            crate::cache::CompactLayerRef::Missing => LayerSource::Missing,
            crate::cache::CompactLayerRef::Inline(b) => LayerSource::Inline(b.clone()),
            crate::cache::CompactLayerRef::Native { length } => {
                let coords = [init, statistic, lead, 0, 0]
                    .into_iter()
                    .map(|v| u32::try_from(v).map_err(|_| LayoutError::new(var_name, "chunk index overflow")))
                    .collect::<Result<Vec<u32>, _>>()?;
                LayerSource::NativeRef {
                    path: make_path()?,
                    coords: ChunkIndices(coords),
                    length: *length,
                }
            }
            crate::cache::CompactLayerRef::Virtual {
                prefix,
                suffix,
                start,
                end,
                checksum,
            } => LayerSource::Virtual {
                url: format!("{prefix}{suffix}"),
                range: *start..*end,
                checksum: checksum.clone(),
            },
        })
    };

    if missing.is_empty() {
        let table = existing.expect("table present when missing is empty");
        return leads
            .iter()
            .map(|&lead| to_source(lead, &table.entries[&lead]))
            .collect();
    }

    let fetched = resolve_layers(session, is_wn3, var_name, shape, init, statistic, &missing).await?;
    let mut merged = existing
        .map(|t| (*t.entries).clone())
        .unwrap_or_default();
    let mut prefix_interner: Option<Arc<str>> = merged.values().find_map(|entry| {
        if let crate::cache::CompactLayerRef::Virtual { prefix, .. } = entry {
            Some(Arc::clone(prefix))
        } else {
            None
        }
    });
    for (&lead, src) in missing.iter().zip(fetched.iter()) {
        let compact = match src {
            LayerSource::Missing => crate::cache::CompactLayerRef::Missing,
            LayerSource::Inline(b) => crate::cache::CompactLayerRef::Inline(b.clone()),
            LayerSource::NativeRef { length, .. } => {
                crate::cache::CompactLayerRef::Native { length: *length }
            }
            LayerSource::Virtual {
                url,
                range,
                checksum,
            } => {
                let split = url.rfind('/').map(|i| i + 1).unwrap_or(0);
                let pref_str = &url[..split];
                let suf_str = &url[split..];
                let prefix = match &prefix_interner {
                    Some(existing_pref) if existing_pref.as_ref() == pref_str => {
                        Arc::clone(existing_pref)
                    }
                    _ => {
                        let p: Arc<str> = Arc::from(pref_str);
                        prefix_interner = Some(Arc::clone(&p));
                        p
                    }
                };
                crate::cache::CompactLayerRef::Virtual {
                    prefix,
                    suffix: suf_str.into(),
                    start: range.start,
                    end: range.end,
                    checksum: checksum.clone(),
                }
            }
            #[cfg(test)]
            LayerSource::StoreFallback { length, .. } => {
                crate::cache::CompactLayerRef::Native { length: *length }
            }
        };
        merged.insert(lead, compact);
    }
    let weight_bytes: u64 = 64
        + prefix_interner.as_ref().map_or(0, |p| p.len() as u64)
        + merged
            .values()
            .map(crate::cache::CompactLayerRef::estimated_bytes)
            .sum::<u64>();
    let entries = Arc::new(merged);
    cache.insert_layers(
        meta_cache_bytes,
        key,
        Arc::new(crate::cache::CompactLayerTable {
            entries: Arc::clone(&entries),
            weight_bytes,
        }),
    );
    leads
        .iter()
        .map(|&lead| to_source(lead, &entries[&lead]))
        .collect()
}

/// Resolve every lead's chunk payload in a single node lookup and concurrent
/// manifest fetch, validating all compressed lengths and virtual prefixes before
/// issuing any variable data GETs.
pub(crate) async fn resolve_layers(
    session: &Session,
    is_wn3: bool,
    var_name: &str,
    shape: GridShape,
    init: u64,
    statistic: u64,
    leads: &[u64],
) -> Result<Vec<LayerSource>, ReaderError> {
    if leads.is_empty() {
        return Ok(Vec::new());
    }
    let length = layer_bytes(shape)?;
    let limit = zstd::zstd_safe::compress_bound(length) as u64;
    let path = IcechunkPath::try_from(format!("/{var_name}").as_str())
        .map_err(|e| LayoutError::new(var_name, e.to_string()))?;
    let coords: Vec<ChunkIndices> = leads
        .iter()
        .map(|&lead| {
            let indices = [init, statistic, lead, 0, 0]
                .into_iter()
                .map(|v| u32::try_from(v).map_err(|_| LayoutError::new(var_name, "chunk index overflow")))
                .collect::<Result<Vec<u32>, _>>()?;
            Ok::<_, ReaderError>(ChunkIndices(indices))
        })
        .collect::<Result<_, _>>()?;
    let payloads = session
        .get_chunk_refs_batch(&path, &coords)
        .await
        .map_err(|e| {
            SessionError::Transport(redact(&format!(
                "resolving statistical layer manifest failed: {e}"
            )))
        })?;
    let mut sources = Vec::with_capacity(leads.len());
    for (payload, coord) in payloads.into_iter().zip(coords) {
        let source = match payload {
            None => LayerSource::Missing,
            Some(ChunkPayload::Inline(bytes)) => {
                if bytes.len() as u64 > limit {
                    return Err(ReaderError::Budget("oversized compressed layer".into()));
                }
                LayerSource::Inline(bytes)
            }
            Some(ChunkPayload::Ref(chunk_ref)) => {
                if chunk_ref.length > limit {
                    return Err(ReaderError::Budget("oversized compressed layer".into()));
                }
                LayerSource::NativeRef {
                    path: path.clone(),
                    coords: coord,
                    length: chunk_ref.length,
                }
            }
            Some(ChunkPayload::Virtual(vref)) => {
                if !is_wn3 {
                    return Err(SessionError::Transport(
                        "virtual chunks are only permitted for published WeatherNext 3 repositories"
                            .into(),
                    )
                    .into());
                }
                let end = vref
                    .offset
                    .checked_add(vref.length)
                    .ok_or_else(|| ReaderError::Budget("oversized compressed layer".into()))?;
                if vref.length > limit {
                    return Err(ReaderError::Budget("oversized compressed layer".into()));
                }
                crate::transport::wn3_chunk_key(vref.location.url())
                    .map_err(|_| SessionError::Transport("invalid WeatherNext 3 chunk location".into()))?;
                let range = vref.offset..end;
                crate::transport::validate_wn3_range(&range)
                    .map_err(|_| ReaderError::Budget("oversized compressed layer".into()))?;
                LayerSource::Virtual {
                    url: vref.location.url().to_owned(),
                    range,
                    checksum: vref.checksum,
                }
            }
            Some(other) => {
                return Err(LayoutError::new(
                    var_name,
                    format!("unsupported statistical chunk payload: {:?}", std::mem::discriminant(&other)),
                )
                .into());
            }
        };
        sources.push(source);
    }
    Ok(sources)
}

pub(crate) fn missing_fill_value(name: &str, fill_value: &FillValue) -> Result<f32, ReaderError> {
    decode_fill_value(fill_value).ok_or_else(|| LayoutError::new(name, "invalid float32 fill").into())
}

/// Reusable streaming Zstd decompression context and output buffer.
pub(crate) struct ReusableZstdDecoder {
    dctx: DCtx<'static>,
    out_buf: Vec<u8>,
}

impl ReusableZstdDecoder {
    pub(crate) fn new() -> Result<Self, ReaderError> {
        let mut dctx = DCtx::create();
        dctx.set_parameter(DParameter::WindowLogMax(DEFAULT_WINDOW_LOG))
            .map_err(|code| {
                SessionError::Transport(format!("zstd window limit error: {code}"))
            })?;
        Ok(Self {
            dctx,
            out_buf: vec![0u8; BUFFER_BYTES],
        })
    }

    pub(crate) fn begin_layer(
        &mut self,
        layer: Layer,
        name: &str,
        shape: GridShape,
        expected_encoded_len: Option<u64>,
    ) -> Result<LayerStreamState, ReaderError> {
        self.dctx
            .reset(ResetDirective::SessionOnly)
            .map_err(|code| {
                SessionError::Transport(redact(&format!(
                    "reading {name} layer failed: zstd reset error {code}"
                )))
            })?;
        self.dctx
            .set_parameter(DParameter::WindowLogMax(DEFAULT_WINDOW_LOG))
            .map_err(|code| {
                SessionError::Transport(redact(&format!(
                    "reading {name} layer failed: zstd window limit error {code}"
                )))
            })?;
        let expected_decoded_len = layer_bytes(shape)?;
        if let Some(len) = expected_encoded_len {
            if len > zstd::zstd_safe::compress_bound(expected_decoded_len) as u64 {
                return Err(ReaderError::Budget("oversized compressed layer".into()));
            }
        }
        Ok(LayerStreamState {
            layer,
            expected_decoded_len,
            expected_encoded_len,
            carry_len: 0,
            emitted_bytes: 0,
            consumed_bytes: 0,
            next_point_idx: 0,
            frame_done: false,
            header_buf: [0u8; 18],
            header_len: 0,
            header_checked: false,
            values: Vec::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn feed(
        &mut self,
        state: &mut LayerStreamState,
        name: &str,
        input: &[u8],
        points: &[StatisticalPoint],
        execution: &Execution,
        is_cancelled: &impl Fn() -> bool,
        on_large_window: &mut impl FnMut() -> Result<(), ReaderError>,
        mut band_writer: Option<&mut crate::tile_cache::TileBandWriter>,
    ) -> Result<(), ReaderError> {
        let failure = |message: String| {
            SessionError::Transport(redact(&format!("reading {name} layer failed: {message}")))
        };
        if input.is_empty() {
            return Ok(());
        }
        if state.frame_done {
            return Err(failure("unexpected trailing layer data".into()).into());
        }
        if !state.header_checked {
            let take = input.len().min(state.header_buf.len() - state.header_len);
            state.header_buf[state.header_len..state.header_len + take]
                .copy_from_slice(&input[..take]);
            state.header_len += take;
            if let Some(window_bytes) = parse_zstd_window_size(&state.header_buf[..state.header_len])
            {
                state.header_checked = true;
                if window_bytes > SMALL_WINDOW_BYTES {
                    on_large_window()?;
                    self.dctx
                        .set_parameter(DParameter::WindowLogMax(WINDOW_LOG))
                        .map_err(|code| failure(format!("zstd window limit error {code}")))?;
                }
            } else if state.header_len == state.header_buf.len() {
                // Unknown/non-standard header: keep DEFAULT_WINDOW_LOG (2 MiB)
                // so DCtx rejects oversized windows if it parses at all.
                state.header_checked = true;
            }
        }
        if state.values.capacity() == 0 && !points.is_empty() {
            state.values.reserve(points.len());
        }
        state.consumed_bytes = state.consumed_bytes.saturating_add(input.len() as u64);
        if let Some(max_len) = state.expected_encoded_len {
            if state.consumed_bytes > max_len {
                return Err(failure("layer exceeds manifest length".into()).into());
            }
        }

        let mut in_buf = InBuffer::around(input);
        while in_buf.pos() < input.len() {
            execution.check_active()?;
            if is_cancelled() {
                return Err(failure("HTTPS request cancelled".into()).into());
            }
            if state.frame_done {
                return Err(failure("unexpected trailing layer data".into()).into());
            }
            let max_out = self.out_buf.len().min(
                state
                    .expected_decoded_len
                    .saturating_sub(state.emitted_bytes)
                    .saturating_add(state.carry_len),
            );
            let mut out_buf = OutBuffer::around_pos(&mut self.out_buf[..max_out], state.carry_len);
            let before_out = out_buf.pos();
            let ret = self
                .dctx
                .decompress_stream(&mut out_buf, &mut in_buf)
                .map_err(|code| {
                    failure(zstd::zstd_safe::get_error_name(code).to_owned())
                })?;
            let filled = out_buf.pos();
            if filled == before_out && ret != 0 && in_buf.pos() == input.len() {
                break;
            }
            if filled == before_out && ret != 0 && filled == max_out {
                return Err(failure("unexpected trailing layer data".into()).into());
            }
            // Only inspect complete 4-byte f32 samples; carry any 0..3 tail bytes.
            let complete = filled & !3;
            if complete > 0 {
                if let Some(writer) = band_writer.as_deref_mut() {
                    if writer.push_raw_bytes(&self.out_buf[..complete]).is_err() {
                        // Best-effort cache write failure must not abort the query.
                        band_writer = None;
                    }
                }
                let start = state.emitted_bytes;
                let end = start + complete;
                while state.next_point_idx < points.len() {
                    let pt = &points[state.next_point_idx];
                    if pt.byte_offset >= end {
                        break;
                    }
                    let i = pt.byte_offset - start;
                    let raw = f32::from_le_bytes(self.out_buf[i..i + 4].try_into().unwrap());
                    let val = if state.layer.scale == 1.0 && state.layer.offset == 0.0 {
                        raw
                    } else if state.layer.scale == 1.0 {
                        raw + state.layer.offset
                    } else {
                        raw / state.layer.scale + state.layer.offset
                    };
                    state.values.push(val);
                    state.next_point_idx += 1;
                }
                state.emitted_bytes = end;
                let leftover = filled - complete;
                if leftover > 0 {
                    self.out_buf.copy_within(complete..filled, 0);
                }
                state.carry_len = leftover;
            } else {
                state.carry_len = filled;
            }
            if ret == 0 {
                state.frame_done = true;
                if in_buf.pos() < input.len() {
                    return Err(failure("unexpected trailing layer data".into()).into());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(
        &self,
        state: LayerStreamState,
        name: &str,
    ) -> Result<Vec<f32>, ReaderError> {
        let failure = |message: String| {
            SessionError::Transport(redact(&format!("reading {name} layer failed: {message}")))
        };
        if !state.frame_done || state.carry_len != 0 {
            return Err(failure("truncated zstd layer frame".into()).into());
        }
        if let Some(expected) = state.expected_encoded_len {
            if state.consumed_bytes != expected {
                return Err(failure(
                    "statistical layer length differs from the snapshot manifest".into(),
                )
                .into());
            }
        }
        if state.emitted_bytes != state.expected_decoded_len {
            return Err(failure("truncated decoded layer payload".into()).into());
        }
        Ok(state.values)
    }

    pub(crate) fn decode_slice(
        &mut self,
        layer: Layer,
        name: &str,
        encoded: &[u8],
        shape: GridShape,
        points: &[StatisticalPoint],
        execution: &Execution,
        is_cancelled: &impl Fn() -> bool,
        on_large_window: &mut impl FnMut() -> Result<(), ReaderError>,
    ) -> Result<Vec<f32>, ReaderError> {
        let mut state = self.begin_layer(layer, name, shape, Some(encoded.len() as u64))?;
        self.feed(
            &mut state,
            name,
            encoded,
            points,
            execution,
            is_cancelled,
            on_large_window,
            None,
        )?;
        self.finish(state, name)
    }
}

/// Inspect an RFC 8878 Zstd frame header and return its declared window size.
/// Returns `None` while more header bytes are needed or if magic does not match.
fn parse_zstd_window_size(buf: &[u8]) -> Option<u64> {
    if buf.len() < 5 {
        return None;
    }
    let magic = u32::from_le_bytes(buf[0..4].try_into().ok()?);
    if magic != 0xFD2F_B528 {
        return None;
    }
    let fhd = buf[4];
    let single_segment = (fhd >> 5) & 1 != 0;
    let fcs_flag = fhd >> 6;
    let dict_id_flag = fhd & 3;
    if !single_segment {
        if buf.len() < 6 {
            return None;
        }
        let wd = buf[5];
        let exponent = (wd >> 3) as u32;
        let mantissa = (wd & 7) as u64;
        let base = 1u64.checked_shl(10 + exponent)?;
        return Some(base.saturating_add((base / 8).saturating_mul(mantissa)));
    }
    let dict_id_size = if dict_id_flag == 3 { 4 } else { dict_id_flag as usize };
    let fcs_size = match fcs_flag {
        0 => 1,
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let fcs_start = 5 + dict_id_size;
    if buf.len() < fcs_start + fcs_size {
        return None;
    }
    let fcs = &buf[fcs_start..fcs_start + fcs_size];
    let size = match fcs_size {
        1 => fcs[0] as u64,
        2 => u16::from_le_bytes(fcs.try_into().ok()?) as u64 + 256,
        4 => u32::from_le_bytes(fcs.try_into().ok()?) as u64,
        _ => u64::from_le_bytes(fcs.try_into().ok()?),
    };
    Some(size)
}

pub(crate) struct LayerStreamState {
    layer: Layer,
    expected_decoded_len: usize,
    expected_encoded_len: Option<u64>,
    carry_len: usize,
    emitted_bytes: usize,
    consumed_bytes: u64,
    next_point_idx: usize,
    frame_done: bool,
    header_buf: [u8; 18],
    header_len: usize,
    header_checked: bool,
    values: Vec<f32>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use zarrs::storage::{
        byte_range::ByteRangeIterator, store::AsyncMemoryStore, AsyncMaybeBytesIterator,
        StorageError,
    };

    struct UnavailableStore;

    #[async_trait::async_trait]
    impl AsyncReadableStorageTraits for UnavailableStore {
        async fn get_partial_many<'a>(
            &'a self,
            _key: &StoreKey,
            _ranges: ByteRangeIterator<'a>,
        ) -> Result<AsyncMaybeBytesIterator<'a>, StorageError> {
            Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset).into())
        }

        async fn size_key(&self, _key: &StoreKey) -> Result<Option<u64>, StorageError> {
            Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset).into())
        }

        fn supports_get_partial(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn unavailable_statistical_metadata_is_distinct_from_an_absent_array() {
        assert!(matches!(
            open_layer(Arc::new(UnavailableStore), "wind").await,
            Err(ReaderError::Session(SessionError::Transport(_)))
        ));
        assert!(matches!(
            open_layer(Arc::new(AsyncMemoryStore::new()), "wind").await,
            Err(ReaderError::Layout(_))
        ));
    }

    #[test]
    fn large_zstd_window_gates_budget_and_trailing_chunk_is_rejected() {
        // Stream-compress > 2 MiB with explicit windowLog=22 (4 MiB) and no
        // content size so the frame emits a 4 MiB Window_Descriptor.
        let payload = vec![0u8; 4 * 1024 * 1024];
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        encoder.window_log(22).unwrap();
        encoder.include_contentsize(false).unwrap();
        use std::io::Write;
        encoder.write_all(&payload[..payload.len() / 2]).unwrap();
        encoder.write_all(&payload[payload.len() / 2..]).unwrap();
        let encoded = encoder.finish().unwrap();
        let window = parse_zstd_window_size(&encoded).unwrap();
        assert!(window > SMALL_WINDOW_BYTES, "window={window}");

        let runtime = crate::runtime::DatabaseRuntime::new().unwrap();
        let exec = runtime.begin_execution().unwrap();
        let mut decoder = ReusableZstdDecoder::new().unwrap();
        let shape = GridShape::new(1, 1, 1024, 1024);

        let err = decoder.decode_slice(
            Layer::default(),
            "wind",
            &encoded,
            shape,
            &[],
            &exec,
            &|| false,
            &mut || Err(ReaderError::Budget("denied".into())),
        );
        assert!(matches!(err, Err(ReaderError::Budget(_))));

        let mut granted = 0;
        let mut state = decoder
            .begin_layer(Layer::default(), "wind", shape, Some(encoded.len() as u64))
            .unwrap();
        decoder
            .feed(
                &mut state,
                "wind",
                &encoded,
                &[],
                &exec,
                &|| false,
                &mut || {
                    granted += 1;
                    Ok(())
                },
                None,
            )
            .unwrap();
        assert_eq!(granted, 1);
        assert!(decoder
            .feed(
                &mut state,
                "wind",
                &[0u8],
                &[],
                &exec,
                &|| false,
                &mut || Ok(()),
                None,
            )
            .is_err());
        decoder.finish(state, "wind").unwrap();
        drop(exec);
        std::thread::spawn(move || runtime.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }
}
