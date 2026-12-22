//! Statistical forecasts store one global zstd frame per init/statistic/lead.
//! Decode in source order, keeping only requested points even across the x seam.

use std::io::Read;
use std::sync::Arc;

use bytes::Bytes;
use serde::Deserialize;
use zarrs::array::{Array, ArrayMetadata, ArrayMetadataV3, FillValue};
use zarrs::storage::{AsyncReadableStorageTraits, StoreKey};

use crate::array::{decode_fill_value, open_coordinate, ArrayShape, DataArray, LayoutError};
use crate::blocks::{GridShape, PointSlot};
use crate::reader::{ReaderError, MAX_DECODE_BUFFER_BYTES};
use crate::runtime::Execution;
use crate::session::{redact, SessionError};

pub(crate) async fn select<S: AsyncReadableStorageTraits + 'static>(
    store: Arc<S>,
    requested: &str,
) -> Result<(ArrayShape, u64), ReaderError> {
    let axis = open_coordinate(store, "statistic").await?;
    let mut seen = std::collections::HashSet::new();
    let mut selected = None;
    let mut index = 0;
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
            if label == requested {
                selected = Some(index);
            }
            if label.trim().is_empty() || !seen.insert(label) {
                return Err(
                    LayoutError::new("statistic", "labels must be non-blank and unique").into(),
                );
            }
            index += 1;
        }
    }
    let selected = selected
        .ok_or(crate::coordinates::SelectionError::StatisticNotFound)
        .map_err(crate::coordinates::CoordinateError::from)?;
    Ok((axis.shape, selected))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Layer {
    scale: f32,
    offset: f32,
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

const WINDOW_LOG: u32 = 23;
const BUFFER_BYTES: usize = 128 * 1024;

fn layer_bytes(shape: GridShape) -> Result<usize, ReaderError> {
    shape
        .latitude
        .checked_mul(shape.longitude)
        .and_then(|n| n.checked_mul(4))
        .filter(|&n| n <= MAX_DECODE_BUFFER_BYTES)
        .map(|n| n as usize)
        .ok_or_else(|| ReaderError::Budget("statistical layer exceeds decode budget".into()))
}

pub(crate) fn decode_scratch_bytes(shape: GridShape, points: usize) -> Result<u64, ReaderError> {
    let length = layer_bytes(shape)?;
    // A bounded zstd window, decoder scratch, streaming read buffer and output.
    Ok(((1 << WINDOW_LOG) + 1024 * 1024 + length.min(BUFFER_BYTES) + points * 4) as u64)
}

pub(crate) async fn layer_sizes<S: AsyncReadableStorageTraits + 'static>(
    array: &Array<S>,
    shape: GridShape,
    init: u64,
    statistic: u64,
    leads: &[u64],
) -> Result<Vec<u64>, ReaderError> {
    if leads.is_empty() {
        return Ok(Vec::new());
    }
    let length = layer_bytes(shape)?;
    let limit = zstd::zstd_safe::compress_bound(length) as u64;
    let store = array.storage();
    let mut sizes = Vec::with_capacity(leads.len());
    for &lead in leads {
        // Icechunk resolves this size from the pinned snapshot's manifest. No
        // variable payload is read, even when a later lead is over budget.
        let size = store
            .size_key(&array.chunk_key(&[init, statistic, lead, 0, 0]))
            .await
            .map_err(|e| {
                SessionError::Transport(redact(&format!(
                    "checking statistical layer size failed: {e}"
                )))
            })?
            .unwrap_or(0);
        if size > limit {
            return Err(ReaderError::Budget("oversized compressed layer".into()));
        }
        sizes.push(size);
    }
    Ok(sizes)
}

pub(crate) fn missing_fill_value(name: &str, fill_value: &FillValue) -> Result<f32, ReaderError> {
    decode_fill_value(fill_value).ok_or_else(|| LayoutError::new(name, "invalid float32 fill").into())
}

pub(crate) async fn fetch<S: AsyncReadableStorageTraits + 'static>(
    data: &DataArray<S>,
    init: u64,
    statistic: u64,
    lead: u64,
    shape: GridShape,
) -> Result<Option<Bytes>, ReaderError> {
    let failure = |message: String| {
        SessionError::Transport(redact(&format!(
            "reading {} layer failed: {message}",
            data.name
        )))
    };
    let Some(encoded) = data
        .array
        .async_retrieve_encoded_chunk(&[init, statistic, lead, 0, 0])
        .await
        .map_err(|e| failure(e.to_string()))?
    else {
        return Ok(None);
    };
    let length = layer_bytes(shape)?;
    if encoded.len() > zstd::zstd_safe::compress_bound(length) {
        return Err(ReaderError::Budget("oversized compressed layer".into()));
    }
    Ok(Some(encoded))
}

impl Layer {
    pub(crate) fn decode_samples(
        self,
        name: &str,
        encoded: &[u8],
        shape: GridShape,
        points: &[PointSlot],
        execution: &Execution,
        is_cancelled: impl Fn() -> bool,
    ) -> Result<Vec<f32>, ReaderError> {
        let failure = |message: String| {
            SessionError::Transport(redact(&format!("reading {name} layer failed: {message}")))
        };
        let length = layer_bytes(shape)?;
        if encoded.len() > zstd::zstd_safe::compress_bound(length) {
            return Err(ReaderError::Budget("oversized compressed layer".into()));
        }
        let io_error = |e: std::io::Error| failure(e.to_string());
        let mut decoder = zstd::Decoder::with_buffer(encoded).map_err(io_error)?;
        decoder.window_log_max(WINDOW_LOG).map_err(io_error)?;
        let mut buffer = vec![0; length.min(BUFFER_BYTES)];
        let mut values = Vec::with_capacity(points.len());
        let mut points = points.iter().peekable();
        for start in (0..length).step_by(BUFFER_BYTES) {
            execution.check_active()?;
            if is_cancelled() {
                return Err(failure("HTTPS request cancelled".into()).into());
            }
            let n = buffer.len().min(length - start);
            decoder.read_exact(&mut buffer[..n]).map_err(io_error)?;
            // Block planning sorts points by source row, then column within a chunk.
            while let Some(point) = points.peek() {
                let position = (point.local_lat * shape.longitude + point.local_lon) as usize * 4;
                if position >= start + n {
                    break;
                }
                let i = position - start;
                let value = f32::from_le_bytes(buffer[i..i + 4].try_into().unwrap());
                values.push(value / self.scale + self.offset);
                points.next();
            }
        }
        if decoder.read(&mut buffer[..1]).map_err(io_error)? != 0 {
            return Err(failure("unexpected trailing layer data".into()).into());
        }
        Ok(values)
    }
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
}
