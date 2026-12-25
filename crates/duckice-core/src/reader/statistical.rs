//! Planning and continuous lead-ordered streaming for WN3's statistical layers.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use zarrs::storage::AsyncReadableStorageTraits;

use super::{
    table_bytes, BlockError, BudgetLease, BudgetTracker, ColumnarResult, Execution, MultiReader,
    PlannedVariable, ReadStats, ReaderError, ResultLayout, StatisticalPoint,
    MAX_DECODE_BUFFER_BYTES,
};
use crate::session::{redact, SessionError};
use crate::statistic::{LayerSource, ReusableZstdDecoder, LARGE_WINDOW_EXTRA_BYTES};

const MAX_STAT_FETCH_CONCURRENCY: usize = 8;
/// Coalesce streaming HTTP/1.1 bytes before hopping onto a blocking decode worker.
const FEED_COALESCE_BYTES: usize = 256 * 1024;

struct DecoderGuard {
    pool: Arc<Mutex<Vec<ReusableZstdDecoder>>>,
    decoder: Option<ReusableZstdDecoder>,
}

impl DecoderGuard {
    fn acquire(pool: Arc<Mutex<Vec<ReusableZstdDecoder>>>) -> Result<Self, ReaderError> {
        let existing = pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop();
        let decoder = match existing {
            Some(d) => d,
            None => ReusableZstdDecoder::new()?,
        };
        Ok(Self {
            pool,
            decoder: Some(decoder),
        })
    }

    fn as_mut(&mut self) -> &mut ReusableZstdDecoder {
        self.decoder.as_mut().expect("decoder present")
    }
}

impl Drop for DecoderGuard {
    fn drop(&mut self) {
        if let Some(d) = self.decoder.take() {
            self.pool
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(d);
        }
    }
}

pub(super) fn reserve_layer_size_tables(
    remaining: u64,
    layer_count: usize,
    variable_count: usize,
) -> Result<u64, BlockError> {
    let entries = layer_count
        .checked_mul(variable_count)
        .ok_or(BlockError::Budget)?;
    remaining
        .checked_sub(table_bytes::<LayerSource>(entries)?)
        .ok_or(BlockError::Budget)
}

struct DecodedLayer {
    stat_pos: usize,
    var_idx: usize,
    lead_pos: usize,
    fetched_bytes: u64,
    fetch_us: u64,
    decode_us: u64,
    decode_wait_us: u64,
    samples: Vec<f32>,
}

enum AttemptError {
    Transport(crate::transport::TransportError),
    Fatal(ReaderError),
}

#[derive(Default)]
struct StreamLayerCounters {
    fetched_bytes: u64,
    fetch_us: u64,
    decode_us: u64,
    decode_wait_us: u64,
}

struct Wn3StreamDecodeCtx {
    layer: crate::statistic::Layer,
    name: String,
    shape: crate::blocks::GridShape,
    points: Arc<[StatisticalPoint]>,
    pool: Arc<Mutex<Vec<ReusableZstdDecoder>>>,
    tile_cache: Option<crate::tile_cache::TileCache>,
    tile_key: Option<[u8; 32]>,
    reservation: BudgetLease,
    exec: Execution,
    cancel: CancellationToken,
    texec: crate::transport::ExecutionContext,
    large_window_reserved: Arc<AtomicBool>,
}

struct StreamFlushState {
    decoder: DecoderGuard,
    state: crate::statistic::LayerStreamState,
    band_writer: Option<crate::tile_cache::TileBandWriter>,
}

impl Wn3StreamDecodeCtx {
    async fn flush_buf(
        &self,
        mut flush_state: StreamFlushState,
        mut buf: Vec<u8>,
        counters: &Mutex<StreamLayerCounters>,
    ) -> Result<(StreamFlushState, Vec<u8>), ReaderError> {
        let wait_started = Instant::now();
        let permit = self.exec.acquire_streaming_decode_permit().await?;
        let decode_wait_us = wait_started.elapsed().as_micros().min(u64::MAX as u128) as u64;
        self.texec.record_decode_wait_us(decode_wait_us);
        let exec_blocking = self.exec.clone();
        let cancel = self.cancel.clone();
        let reservation = self.reservation.clone();
        let large_window_reserved = Arc::clone(&self.large_window_reserved);
        let name = self.name.clone();
        let points = Arc::clone(&self.points);
        let (flush_state, buf, elapsed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            exec_blocking.check_active()?;
            if cancel.is_cancelled() {
                return Err(SessionError::Transport("HTTPS request cancelled".into()).into());
            }
            let started = Instant::now();
            flush_state.decoder.as_mut().feed(
                &mut flush_state.state,
                &name,
                &buf,
                &points,
                &exec_blocking,
                &|| cancel.is_cancelled(),
                &mut || {
                    if !large_window_reserved.load(Ordering::Acquire) {
                        reservation.try_add(LARGE_WINDOW_EXTRA_BYTES)?;
                        large_window_reserved.store(true, Ordering::Release);
                    }
                    Ok(())
                },
                flush_state.band_writer.as_mut(),
            )?;
            let elapsed = started.elapsed().as_micros() as u64;
            buf.clear();
            Ok::<_, ReaderError>((flush_state, buf, elapsed))
        })
        .await
        .map_err(|e| {
            ReaderError::Session(SessionError::Transport(redact(&format!(
                "statistical decode task failed: {e}"
            ))))
        })??;
        let mut c = counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        c.decode_us = c.decode_us.saturating_add(elapsed);
        c.decode_wait_us = c.decode_wait_us.saturating_add(decode_wait_us);
        Ok((flush_state, buf))
    }
}

async fn decode_wn3_stream_with_retry<F, Fut>(
    mut open_stream: F,
    ctx: Wn3StreamDecodeCtx,
) -> Result<(Vec<f32>, StreamLayerCounters), ReaderError>
where
    F: FnMut() -> Fut,
    Fut: Future<
        Output = Result<
            (crate::transport::Wn3ByteStream, (Option<String>, Option<u32>)),
            crate::transport::TransportError,
        >,
    >,
{
    let band_reserved = AtomicBool::new(false);
    let counters = Mutex::new(StreamLayerCounters::default());
    let ctx_ref = &ctx;
    let band_reserved_ref = &band_reserved;
    let counters_ref = &counters;

    let samples = crate::transport::retry_with_backoff(
        &ctx.texec,
        Some(&ctx.cancel),
        |err| matches!(err, AttemptError::Transport(t) if t.is_retryable()),
        |err| AttemptError::Fatal(SessionError::from(err).into()),
        || {
            let open_fut = open_stream();
            async move {
                ctx_ref
                    .exec
                    .check_active()
                    .map_err(|e| AttemptError::Fatal(e.into()))?;
                if ctx_ref.cancel.is_cancelled() {
                    return Err(AttemptError::Fatal(
                        SessionError::Transport("HTTPS request cancelled".into()).into(),
                    ));
                }
                let open_started = Instant::now();
                let (mut stream, _) = open_fut.await.map_err(AttemptError::Transport)?;
                {
                    let mut c = counters_ref
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    c.fetch_us = c
                        .fetch_us
                        .saturating_add(open_started.elapsed().as_micros() as u64);
                }
                let expected_len = stream.expected_len();
                let band_writer = match (ctx_ref.tile_cache.as_ref(), ctx_ref.tile_key) {
                    (Some(tc), Some(key)) => {
                        if !band_reserved_ref.load(Ordering::Acquire) {
                            let band_bytes =
                                crate::tile_cache::TileCache::band_buffer_bytes(ctx_ref.shape);
                            if ctx_ref.reservation.try_add(band_bytes).is_ok() {
                                band_reserved_ref.store(true, Ordering::Release);
                            }
                        }
                        if band_reserved_ref.load(Ordering::Acquire) {
                            tc.begin_write(&key, ctx_ref.shape).ok().flatten()
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                let mut decoder = DecoderGuard::acquire(Arc::clone(&ctx_ref.pool))
                    .map_err(AttemptError::Fatal)?;
                let state = decoder
                    .as_mut()
                    .begin_layer(ctx_ref.layer, &ctx_ref.name, ctx_ref.shape, Some(expected_len))
                    .map_err(AttemptError::Fatal)?;
                let mut flush_state = StreamFlushState {
                    decoder,
                    state,
                    band_writer,
                };
                let mut pending_in = Vec::<u8>::with_capacity(FEED_COALESCE_BYTES);
                loop {
                    ctx_ref
                        .exec
                        .check_active()
                        .map_err(|e| AttemptError::Fatal(e.into()))?;
                    if ctx_ref.cancel.is_cancelled() {
                        return Err(AttemptError::Fatal(
                            SessionError::Transport("HTTPS request cancelled".into()).into(),
                        ));
                    }
                    let read_started = Instant::now();
                    let chunk = stream
                        .next_chunk()
                        .await
                        .map_err(AttemptError::Transport)?;
                    {
                        let mut c = counters_ref
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        c.fetch_us = c
                            .fetch_us
                            .saturating_add(read_started.elapsed().as_micros() as u64);
                    }
                    let Some(chunk) = chunk else {
                        break;
                    };
                    if chunk.is_empty() {
                        continue;
                    }
                    {
                        let mut c = counters_ref
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        c.fetched_bytes = c.fetched_bytes.saturating_add(chunk.len() as u64);
                    }
                    pending_in.extend_from_slice(&chunk);
                    if pending_in.len() >= FEED_COALESCE_BYTES {
                        let buf = std::mem::take(&mut pending_in);
                        let (next_state, buf) = ctx_ref
                            .flush_buf(flush_state, buf, counters_ref)
                            .await
                            .map_err(AttemptError::Fatal)?;
                        flush_state = next_state;
                        pending_in = buf;
                    }
                }
                if !pending_in.is_empty() {
                    let buf = std::mem::take(&mut pending_in);
                    let (next_state, _buf) = ctx_ref
                        .flush_buf(flush_state, buf, counters_ref)
                        .await
                        .map_err(AttemptError::Fatal)?;
                    flush_state = next_state;
                }
                let fin_started = Instant::now();
                let samples = flush_state
                    .decoder
                    .as_mut()
                    .finish(flush_state.state, &ctx_ref.name)
                    .map_err(AttemptError::Fatal)?;
                if let Some(writer) = flush_state.band_writer {
                    let _ = tokio::task::spawn_blocking(move || writer.commit()).await;
                }
                {
                    let mut c = counters_ref
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    c.decode_us = c
                        .decode_us
                        .saturating_add(fin_started.elapsed().as_micros() as u64);
                }
                Ok(samples)
            }
        },
    )
    .await
    .map_err(|err| match err {
        AttemptError::Transport(t) => SessionError::from(t).into(),
        AttemptError::Fatal(r) => r,
    })?;
    let counters = counters
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok((samples, counters))
}

enum NativeFetchError {
    Retryable(ReaderError),
    Fatal(ReaderError),
}

impl NativeFetchError {
    fn into_reader_error(self) -> ReaderError {
        match self {
            Self::Retryable(err) | Self::Fatal(err) => err,
        }
    }
}

/// True only for mid-stream transport failures on `LayerSource::NativeRef`
/// that `object_store::RetryableRequest` does not retry (headers already
/// arrived, so body idle timeout or abrupt disconnect surfaces here). Excludes
/// errors already retried by `object_store` ("after N retries") and
/// cancellation/integrity errors.
fn is_retryable_native_stream_error(message: &str) -> bool {
    if message.contains("after ") && message.contains("retries") {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("https request timed out")
        || lower.contains("https response body failed")
        || lower.contains("streaming error")
        || lower.contains("streamingerror")
        || lower.contains("incompletemessage")
        || lower.contains("connection reset")
        || lower.contains("unexpected eof")
}

async fn fetch_native_layer_with_retry<F, Fut>(
    mut fetch_once: F,
    expected_len: u64,
    exec: &Execution,
    cancel: &CancellationToken,
    transport_exec: Option<&crate::transport::ExecutionContext>,
) -> Result<(Bytes, u64), ReaderError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Bytes, NativeFetchError>>,
{
    let fetch_started = Instant::now();
    let run_attempt = |fut: Fut| async move {
        exec.check_active()
            .map_err(|e| NativeFetchError::Fatal(e.into()))?;
        if cancel.is_cancelled() {
            return Err(NativeFetchError::Fatal(
                SessionError::Transport("HTTPS request cancelled".into()).into(),
            ));
        }
        let encoded = fut.await?;
        if encoded.len() as u64 != expected_len {
            return Err(NativeFetchError::Fatal(
                SessionError::Transport(
                    "statistical layer length differs from the snapshot manifest".into(),
                )
                .into(),
            ));
        }
        Ok(encoded)
    };
    let encoded = if let Some(texec) = transport_exec {
        crate::transport::retry_with_backoff(
            texec,
            Some(cancel),
            |err| matches!(err, NativeFetchError::Retryable(_)),
            |err| NativeFetchError::Fatal(SessionError::from(err).into()),
            || run_attempt(fetch_once()),
        )
        .await
        .map_err(NativeFetchError::into_reader_error)?
    } else {
        run_attempt(fetch_once())
            .await
            .map_err(NativeFetchError::into_reader_error)?
    };
    let fetch_us = fetch_started.elapsed().as_micros() as u64;
    Ok((encoded, fetch_us))
}

struct PendingLead {
    result: ColumnarResult,
    remaining_vars: usize,
    lease: BudgetLease,
}

impl<S: AsyncReadableStorageTraits + 'static> MultiReader<S> {
    fn scatter_points(
        var: &PlannedVariable<S>,
        points: &[StatisticalPoint],
        values: impl IntoIterator<Item = f32>,
        row_lead_base: usize,
        col_values: &mut [f32],
        col_validity: &mut [u8],
    ) {
        for (point, value) in points.iter().zip(values) {
            if !crate::array::is_missing(value, &var.data.missing_values) {
                for row in point.row_start..point.row_end {
                    let row_idx = row_lead_base + row as usize;
                    col_values[row_idx] = value;
                    col_validity[row_idx / 8] |= 1 << (row_idx % 8);
                }
            }
        }
    }

    fn fill_missing_layer(
        &self,
        var_idx: usize,
        row_lead_base: usize,
        result: &mut ColumnarResult,
        stats: &mut ReadStats,
    ) -> Result<(), ReaderError> {
        let var = &self.variables[var_idx];
        let fill =
            crate::statistic::missing_fill_value(&var.data.name, var.data.array.fill_value())?;
        if !crate::array::is_missing(fill, &var.data.missing_values) {
            Self::scatter_points(
                var,
                &var.spatial_points,
                std::iter::repeat_n(fill, var.spatial_points.len()),
                row_lead_base,
                &mut result.values[var_idx],
                &mut result.validities[var_idx],
            );
        }
        stats.decoded_chunks += 1;
        stats.decoded_elements += var.spatial_points.len();
        Ok(())
    }

    fn task_reserved_bytes(
        &self,
        stat_pos: usize,
        var_idx: usize,
        lead_pos: usize,
        allow_split: bool,
    ) -> (bool, u64) {
        let var = &self.variables[var_idx];
        let source = &var.layer_sources[stat_pos][lead_pos];
        let use_split = match source {
            LayerSource::Virtual { range, .. } => {
                let len = range.end - range.start;
                allow_split
                    && len > crate::transport::WN3_SPLIT_MIN_BYTES
                    && len.saturating_add(var.decode_scratch_bytes) <= MAX_DECODE_BUFFER_BYTES
            }
            _ => false,
        };
        let bytes = match source {
            LayerSource::Virtual { range, .. } if use_split => var
                .decode_scratch_bytes
                .saturating_add(range.end - range.start),
            LayerSource::Virtual { .. } | LayerSource::Inline(_) => var.decode_scratch_bytes,
            LayerSource::NativeRef { length, .. } => {
                var.decode_scratch_bytes.saturating_add(*length)
            }
            #[cfg(test)]
            LayerSource::StoreFallback { length, .. } => {
                var.decode_scratch_bytes.saturating_add(*length)
            }
            LayerSource::Missing => 0,
        };
        (use_split, bytes)
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_layer_task(
        &self,
        tasks: &mut JoinSet<Result<DecodedLayer, ReaderError>>,
        stat_pos: usize,
        var_idx: usize,
        lead_pos: usize,
        use_split: bool,
        reservation: BudgetLease,
        decoder_pool: &Arc<Mutex<Vec<ReusableZstdDecoder>>>,
        execution: &Execution,
        cancel_token: &CancellationToken,
    ) {
        let var = &self.variables[var_idx];
        let source = var.layer_sources[stat_pos][lead_pos].clone();
        let layer = var.statistical_layer.expect("statistical layer");
        let name = var.data.name.clone();
        let shape = var.chunk_shape;
        let points = Arc::clone(&var.spatial_points);
        let exec = execution.clone();
        let cancel = cancel_token.clone();
        let pool = Arc::clone(decoder_pool);
        let session = self.session.clone();
        let transport_exec = self.transport_execution.clone();
        let tile_cache = self.tile_cache.clone();
        let repo_uri = self.repo_uri.clone();
        let snapshot_id = self.snapshot_id.clone();
        let init_index = self.init_index;
        let stat_index = self.statistic_indices.get(stat_pos).copied().unwrap_or(0);
        let lead_index = self.leads[lead_pos].index as u64;
        #[cfg(test)]
        let data = Arc::clone(&var.data);

        tasks.spawn(async move {
            let tile_key = tile_cache.as_ref().and_then(|_| match &source {
                LayerSource::Virtual {
                    url,
                    range,
                    checksum,
                } => Some(crate::tile_cache::TileCache::key_for_virtual(
                    url,
                    range,
                    checksum.as_ref(),
                )),
                LayerSource::NativeRef { length, .. } => Some(
                    crate::tile_cache::TileCache::key_for_native(
                        &repo_uri,
                        &snapshot_id,
                        &name,
                        init_index,
                        stat_index,
                        lead_index,
                        *length,
                    ),
                ),
                _ => None,
            });

            if let (Some(tc), Some(key)) = (tile_cache.clone(), tile_key) {
                let points_hit = Arc::clone(&points);
                let exec_hit = exec.clone();
                let cancel_hit = cancel.clone();
                let hit = tokio::task::spawn_blocking(move || {
                    exec_hit.check_active()?;
                    if cancel_hit.is_cancelled() {
                        return Err(ReaderError::Session(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )));
                    }
                    let started = Instant::now();
                    let samples = tc.read_layer(&key, shape, layer, &points_hit);
                    Ok::<_, ReaderError>((samples, started.elapsed().as_micros() as u64))
                })
                .await
                .map_err(|e| {
                    ReaderError::Session(SessionError::Transport(redact(&format!(
                        "tile cache read task failed: {e}"
                    ))))
                })??;
                if let (Some(samples), decode_us) = hit {
                    return Ok(DecodedLayer {
                        stat_pos,
                        var_idx,
                        lead_pos,
                        fetched_bytes: 0,
                        fetch_us: 0,
                        decode_us,
                        decode_wait_us: 0,
                        samples,
                    });
                }
            }

            let decode_whole = |encoded: bytes::Bytes,
                                fetch_us: u64,
                                exec: Execution,
                                cancel: CancellationToken,
                                reservation: BudgetLease,
                                pool: Arc<Mutex<Vec<ReusableZstdDecoder>>>,
                                name: String,
                                points: Arc<[StatisticalPoint]>,
                                tile_cache_w: Option<crate::tile_cache::TileCache>,
                                tile_key_w: Option<[u8; 32]>,
                                texec_w: Option<crate::transport::ExecutionContext>| async move {
                let fetched_bytes = encoded.len() as u64;
                let wait_started = Instant::now();
                let permit = exec.acquire_streaming_decode_permit().await?;
                let decode_wait_us = wait_started.elapsed().as_micros().min(u64::MAX as u128) as u64;
                if let Some(texec) = &texec_w {
                    texec.record_decode_wait_us(decode_wait_us);
                }
                let exec_blocking = exec.clone();
                let (samples, decode_us) = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let _reservation = reservation;
                    exec_blocking.check_active()?;
                    if cancel.is_cancelled() {
                        return Err(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )
                        .into());
                    }
                    let mut band_writer = match (tile_cache_w, tile_key_w) {
                        (Some(tc), Some(key)) => {
                            let band_bytes = crate::tile_cache::TileCache::band_buffer_bytes(shape);
                            if _reservation.try_add(band_bytes).is_ok() {
                                tc.begin_write(&key, shape).ok().flatten()
                            } else {
                                None
                            }
                        }
                        _ => None,
                    };
                    let mut decoder = DecoderGuard::acquire(pool)?;
                    let started = Instant::now();
                    let mut state = decoder.as_mut().begin_layer(
                        layer,
                        &name,
                        shape,
                        Some(encoded.len() as u64),
                    )?;
                    decoder.as_mut().feed(
                        &mut state,
                        &name,
                        &encoded,
                        &points,
                        &exec_blocking,
                        &|| cancel.is_cancelled(),
                        &mut || _reservation.try_add(LARGE_WINDOW_EXTRA_BYTES),
                        band_writer.as_mut(),
                    )?;
                    let samples = decoder.as_mut().finish(state, &name)?;
                    if let Some(writer) = band_writer {
                        let _ = writer.commit();
                    }
                    Ok::<_, ReaderError>((samples, started.elapsed().as_micros() as u64))
                })
                .await
                .map_err(|e| {
                    ReaderError::Session(SessionError::Transport(redact(&format!(
                        "statistical decode task failed: {e}"
                    ))))
                })??;
                Ok(DecodedLayer {
                    stat_pos,
                    var_idx,
                    lead_pos,
                    fetched_bytes,
                    fetch_us,
                    decode_us,
                    decode_wait_us,
                    samples,
                })
            };

            match source {
                LayerSource::Virtual {
                    url,
                    range,
                    checksum,
                } => {
                    let texec = transport_exec.ok_or_else(|| {
                        ReaderError::Session(SessionError::Internal(
                            "missing transport execution for WN3 virtual chunk".into(),
                        ))
                    })?;
                    if use_split {
                        let fetch_started = Instant::now();
                        let encoded = crate::transport::fetch_wn3_chunk_split(
                            &url,
                            &range,
                            checksum.as_ref(),
                            crate::transport::WN3_SINGLE_LAYER_MAX_PARTS,
                            &texec,
                        )
                        .await
                        .map_err(SessionError::from)?;
                        let fetch_us = fetch_started.elapsed().as_micros() as u64;
                        decode_whole(
                            encoded,
                            fetch_us,
                            exec,
                            cancel,
                            reservation,
                            pool,
                            name,
                            points,
                            tile_cache,
                            tile_key,
                            Some(texec),
                        )
                        .await
                    } else {
                        let (samples, counters) = decode_wn3_stream_with_retry(
                            || {
                                crate::transport::open_wn3_chunk_stream(
                                    &url,
                                    &range,
                                    checksum.as_ref(),
                                    &texec,
                                )
                            },
                            Wn3StreamDecodeCtx {
                                layer,
                                name,
                                shape,
                                points,
                                pool,
                                tile_cache,
                                tile_key,
                                reservation,
                                exec,
                                cancel,
                                texec: texec.clone(),
                                large_window_reserved: Arc::new(AtomicBool::new(false)),
                            },
                        )
                        .await?;
                        Ok(DecodedLayer {
                            stat_pos,
                            var_idx,
                            lead_pos,
                            fetched_bytes: counters.fetched_bytes,
                            fetch_us: counters.fetch_us,
                            decode_us: counters.decode_us,
                            decode_wait_us: counters.decode_wait_us,
                            samples,
                        })
                    }
                }
                LayerSource::Inline(encoded) => {
                    decode_whole(
                        encoded,
                        0,
                        exec,
                        cancel,
                        reservation,
                        pool,
                        name,
                        points,
                        None,
                        None,
                        transport_exec,
                    )
                    .await
                }
                LayerSource::NativeRef {
                    path,
                    coords,
                    length,
                } => {
                    let session = session.ok_or_else(|| {
                        ReaderError::Session(SessionError::Internal(
                            "missing session for native statistical layer".into(),
                        ))
                    })?;
                    let (encoded, fetch_us) = fetch_native_layer_with_retry(
                        || {
                            let session = Arc::clone(&session);
                            let path = path.clone();
                            let coords = coords.clone();
                            let name = name.clone();
                            let cancel = cancel.clone();
                            let transport_exec = transport_exec.clone();
                            async move {
                                let reader = session
                                    .get_chunk_reader(
                                        &path,
                                        &coords,
                                        &icechunk::format::ByteRange::ALL,
                                    )
                                    .await
                                    .map_err(|e| {
                                        NativeFetchError::Fatal(
                                            SessionError::Transport(redact(&format!(
                                                "reading {name} layer failed: {e}"
                                            )))
                                            .into(),
                                        )
                                    })?
                                    .ok_or_else(|| {
                                        NativeFetchError::Fatal(
                                            SessionError::Transport(
                                                "statistical layer is missing from the snapshot"
                                                    .into(),
                                            )
                                            .into(),
                                        )
                                    })?;
                                reader.await.map_err(|e| {
                                    let raw = format!("{e:?}");
                                    let err: ReaderError = SessionError::Transport(redact(&format!(
                                        "reading {name} layer failed: {e}"
                                    )))
                                    .into();
                                    let can_retry = !cancel.is_cancelled()
                                        && transport_exec.as_ref().is_some_and(|t| {
                                            !t.is_cancelled()
                                                && tokio::time::Instant::now() < t.deadline()
                                        })
                                        && is_retryable_native_stream_error(&raw);
                                    if can_retry {
                                        NativeFetchError::Retryable(err)
                                    } else {
                                        NativeFetchError::Fatal(err)
                                    }
                                })
                            }
                        },
                        length,
                        &exec,
                        &cancel,
                        transport_exec.as_ref(),
                    )
                    .await?;
                    decode_whole(
                        encoded,
                        fetch_us,
                        exec,
                        cancel,
                        reservation,
                        pool,
                        name,
                        points,
                        tile_cache,
                        tile_key,
                        transport_exec,
                    )
                    .await
                }
                #[cfg(test)]
                LayerSource::StoreFallback { key, length } => {
                    let fetch_started = Instant::now();
                    let storage = data.array.storage();
                    let encoded = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            return Err(SessionError::Transport("HTTPS request cancelled".into()).into());
                        }
                        res = storage.get(&key) => res,
                    }
                    .map_err(|e| {
                        SessionError::Transport(redact(&format!(
                            "reading {name} layer failed: {e}"
                        )))
                    })?
                    .ok_or_else(|| {
                        SessionError::Transport(
                            "statistical layer is missing from the snapshot".into(),
                        )
                    })?;
                    let fetch_us = fetch_started.elapsed().as_micros() as u64;
                    if encoded.len() as u64 != length {
                        return Err(SessionError::Transport(
                            "statistical layer length differs from the snapshot manifest".into(),
                        )
                        .into());
                    }
                    decode_whole(
                        encoded,
                        fetch_us,
                        exec,
                        cancel,
                        reservation,
                        pool,
                        name,
                        points,
                        None,
                        None,
                        transport_exec,
                    )
                    .await
                }
                LayerSource::Missing => unreachable!(),
            }
        });
    }

    /// Continuous lead-ordered streaming ring: no 24-lead barrier and no
    /// `wait_for_batch_release`. Prefetches subsequent leads while earlier
    /// `BudgetLease`s are held by DuckDB, bounded strictly by `BudgetTracker`.
    pub(super) async fn read_statistical_stream<E, F, Fut>(
        &self,
        execution: &Execution,
        cancel_token: Option<&CancellationToken>,
        mut emit: F,
    ) -> Result<ReadStats, E>
    where
        E: From<ReaderError>,
        F: FnMut(ColumnarResult, Option<BudgetLease>) -> Fut,
        Fut: Future<Output = Result<(), E>>,
    {
        let rows_per_lead = self.spatial.latitude.len();
        let layout = ResultLayout {
            row_count: self.row_count,
            repo_uri: &self.repo_uri,
            snapshot_id: &self.snapshot_id,
            region_ids: &self.region_ids,
            points: &self.points,
            projected_var_count: self.projected_var_count,
        };
        let overhead = layout.estimate_overhead(
            self.variables
                .iter()
                .map(|v| (v.data.name.as_str(), v.data.units.as_deref())),
            &self.spatial.entities,
        )?;
        let lead_result_bytes =
            layout.estimate_per_lead(rows_per_lead, self.projected_var_count, &self.spatial.entities)?;
        let budget = BudgetTracker::new(MAX_DECODE_BUFFER_BYTES);
        let base_lease = budget.try_reserve(overhead).ok_or_else(|| {
            ReaderError::Budget("statistical stream overhead exceeds 128 MiB budget".into())
        })?;
        let stream_cancel = CancellationToken::new();
        let (ready_tx, mut ready_rx) =
            tokio::sync::mpsc::unbounded_channel::<(ColumnarResult, BudgetLease)>();

        let fetcher = self.run_statistical_ring(
            budget.clone(),
            overhead,
            lead_result_bytes,
            execution,
            cancel_token,
            &stream_cancel,
            ready_tx,
        );
        let consumer = async {
            while let Some((window, lease)) = ready_rx.recv().await {
                emit(window, Some(lease)).await?;
            }
            Ok::<(), E>(())
        };

        tokio::pin!(fetcher);
        tokio::pin!(consumer);
        let mut consumer_done = false;
        let mut fetcher_result: Option<Result<ReadStats, ReaderError>> = None;

        let result = loop {
            tokio::select! {
                biased;
                res = &mut fetcher, if fetcher_result.is_none() => {
                    match res {
                        Ok(stats) => {
                            fetcher_result = Some(Ok(stats));
                            if consumer_done {
                                break Ok(fetcher_result.take().unwrap().unwrap());
                            }
                        }
                        Err(err) => {
                            stream_cancel.cancel();
                            break Err(E::from(err));
                        }
                    }
                }
                res = &mut consumer, if !consumer_done => {
                    match res {
                        Ok(()) => {
                            consumer_done = true;
                            if let Some(fres) = fetcher_result.take() {
                                break fres.map_err(E::from);
                            }
                        }
                        Err(err) => {
                            // Sink failed or cancelled (e.g. early LIMIT / interrupt).
                            // Signal the ring fetcher and await shutdown so permits
                            // release deterministically before returning.
                            stream_cancel.cancel();
                            if fetcher_result.is_none() {
                                let _ = fetcher.await;
                            }
                            break Err(err);
                        }
                    }
                }
            }
        };

        drop(base_lease);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_statistical_ring(
        &self,
        budget: Arc<BudgetTracker>,
        overhead: u64,
        lead_result_bytes: u64,
        execution: &Execution,
        external_cancel: Option<&CancellationToken>,
        stream_cancel: &CancellationToken,
        ready_tx: tokio::sync::mpsc::UnboundedSender<(ColumnarResult, BudgetLease)>,
    ) -> Result<ReadStats, ReaderError> {
        let rows_per_lead = self.spatial.latitude.len();
        let active_vars: Vec<usize> = self
            .variables
            .iter()
            .enumerate()
            .filter_map(|(idx, v)| v.projected.then_some(idx))
            .collect();
        let active_var_count = active_vars.len();
        let stat_count = self.statistic_labels.len().max(1);
        let lead_count = self.leads.len();
        let mut stats = ReadStats {
            peak_buffer_bytes: self.projected_buffer_bytes,
            ..ReadStats::default()
        };

        // Metadata-only projection or SELECT count(*): emit exact rows with
        // zero variable chunk fetches and zero decode tasks.
        if active_var_count == 0 {
            for stat_pos in 0..stat_count {
                let label = self.statistic_labels.get(stat_pos).map(String::as_str);
                for lead_pos in 0..lead_count {
                    if let Err(err) = execution.check_active() {
                        return Err(err.into());
                    }
                    if stream_cancel.is_cancelled()
                        || external_cancel.is_some_and(CancellationToken::is_cancelled)
                        || ready_tx.is_closed()
                    {
                        return Err(ReaderError::Session(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )));
                    }
                    let lease = loop {
                        if let Some(lease) = budget.try_reserve(lead_result_bytes) {
                            break lease;
                        }
                        if overhead.saturating_add(lead_result_bytes) > MAX_DECODE_BUFFER_BYTES {
                            return Err(ReaderError::Budget(
                                "statistical layer exceeds 128 MiB decode buffer budget".into(),
                            ));
                        }
                        let notified = budget.notified();
                        tokio::pin!(notified);
                        if let Some(lease) = budget.try_reserve(lead_result_bytes) {
                            break lease;
                        }
                        let deadline = tokio::time::Instant::from_std(execution.deadline());
                        tokio::select! {
                            biased;
                            _ = tokio::time::sleep_until(deadline) => {
                                return Err(crate::runtime::RuntimeError::DeadlineExceeded.into());
                            }
                            _ = stream_cancel.cancelled() => {
                                return Err(ReaderError::Session(SessionError::Transport(
                                    "HTTPS request cancelled".into(),
                                )));
                            }
                            _ = async {
                                if let Some(tok) = external_cancel {
                                    tok.cancelled().await;
                                } else {
                                    std::future::pending::<()>().await;
                                }
                            } => {
                                return Err(ReaderError::Session(SessionError::Transport(
                                    "HTTPS request cancelled".into(),
                                )));
                            }
                            _ = &mut notified => {}
                        }
                    };
                    let result = self.build_window(&self.leads[lead_pos..lead_pos + 1], label)?;
                    if ready_tx.send((result, lease)).is_err() {
                        return Err(ReaderError::Session(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )));
                    }
                }
            }
            stats.peak_buffer_bytes = stats.peak_buffer_bytes.max(budget.peak());
            drop(ready_tx);
            return Ok(stats);
        }

        let per_stat_tasks = lead_count * active_var_count;
        let task_count = stat_count * per_stat_tasks;
        let mut next_task = 0usize;
        let mut next_emit = (0usize, 0usize);
        let decoder_pool = Arc::new(Mutex::new(Vec::<ReusableZstdDecoder>::new()));
        let mut tasks: JoinSet<Result<DecodedLayer, ReaderError>> = JoinSet::new();
        let mut pending: BTreeMap<(usize, usize), PendingLead> = BTreeMap::new();
        let task_cancel = CancellationToken::new();

        let is_cancelled = || {
            stream_cancel.is_cancelled()
                || external_cancel.is_some_and(CancellationToken::is_cancelled)
                || ready_tx.is_closed()
        };

        let flush_ready = |pending: &mut BTreeMap<(usize, usize), PendingLead>,
                           next_emit: &mut (usize, usize),
                           tx: &tokio::sync::mpsc::UnboundedSender<(
            ColumnarResult,
            BudgetLease,
        )>| {
            while pending
                .get(next_emit)
                .is_some_and(|lead| lead.remaining_vars == 0)
            {
                let lead = pending.remove(next_emit).unwrap();
                next_emit.1 += 1;
                if next_emit.1 == lead_count {
                    next_emit.0 += 1;
                    next_emit.1 = 0;
                }
                if tx.send((lead.result, lead.lease)).is_err() {
                    return false;
                }
            }
            true
        };

        let max_fetch_concurrency = self
            .transport_execution
            .as_ref()
            .map_or(MAX_STAT_FETCH_CONCURRENCY, |t| t.max_in_flight_requests());
        let mut local_decode_wait_us = 0u64;
        while next_task < task_count || !tasks.is_empty() {
            if let Err(err) = execution.check_active() {
                task_cancel.cancel();
                tasks.shutdown().await;
                return Err(err.into());
            }
            if is_cancelled() {
                task_cancel.cancel();
                tasks.shutdown().await;
                return Err(ReaderError::Session(SessionError::Transport(
                    "HTTPS request cancelled".into(),
                )));
            }

            let mut wait_bytes = 0u64;
            while next_task < task_count && tasks.len() < max_fetch_concurrency {
                let stat_pos = next_task / per_stat_tasks;
                let rem = next_task % per_stat_tasks;
                let lead_pos = rem / active_var_count;
                let var_idx = active_vars[rem % active_var_count];
                let key = (stat_pos, lead_pos);
                let is_missing = matches!(
                    self.variables[var_idx].layer_sources[stat_pos][lead_pos],
                    LayerSource::Missing
                );
                let (use_split, task_bytes) = if is_missing {
                    (false, 0)
                } else {
                    self.task_reserved_bytes(stat_pos, var_idx, lead_pos, task_count == 1)
                };
                if overhead
                    .saturating_add(lead_result_bytes)
                    .saturating_add(task_bytes)
                    > MAX_DECODE_BUFFER_BYTES
                {
                    task_cancel.cancel();
                    tasks.shutdown().await;
                    return Err(ReaderError::Budget(
                        "statistical layer exceeds 128 MiB decode buffer budget".into(),
                    ));
                }

                // Ensure PendingLead + BudgetLease exist before spawning any variable
                // for `(stat_pos, lead_pos)` so the head lead can never starve behind later leads.
                if !pending.contains_key(&key) {
                    let Some(lead_lease) = budget.try_reserve(lead_result_bytes) else {
                        wait_bytes = lead_result_bytes;
                        break;
                    };
                    let label = self.statistic_labels.get(stat_pos).map(String::as_str);
                    let result = match self.build_window(&self.leads[lead_pos..lead_pos + 1], label) {
                        Ok(r) => r,
                        Err(err) => {
                            task_cancel.cancel();
                            tasks.shutdown().await;
                            return Err(err);
                        }
                    };
                    pending.insert(
                        key,
                        PendingLead {
                            result,
                            remaining_vars: active_var_count,
                            lease: lead_lease,
                        },
                    );
                }

                if is_missing {
                    next_task += 1;
                    let lead = pending.get_mut(&key).expect("pending lead exists");
                    if let Err(err) =
                        self.fill_missing_layer(var_idx, 0, &mut lead.result, &mut stats)
                    {
                        task_cancel.cancel();
                        tasks.shutdown().await;
                        return Err(err);
                    }
                    lead.remaining_vars -= 1;
                    if !flush_ready(&mut pending, &mut next_emit, &ready_tx) {
                        task_cancel.cancel();
                        tasks.shutdown().await;
                        return Err(ReaderError::Session(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )));
                    }
                    continue;
                }

                let Some(task_lease) = budget.try_reserve(task_bytes) else {
                    wait_bytes = task_bytes;
                    break;
                };
                next_task += 1;
                self.spawn_layer_task(
                    &mut tasks,
                    stat_pos,
                    var_idx,
                    lead_pos,
                    use_split,
                    task_lease,
                    &decoder_pool,
                    execution,
                    &task_cancel,
                );
            }

            if tasks.is_empty() && next_task < task_count {
                if wait_bytes == 0 || overhead.saturating_add(wait_bytes) > MAX_DECODE_BUFFER_BYTES
                {
                    task_cancel.cancel();
                    tasks.shutdown().await;
                    return Err(ReaderError::Budget(
                        "statistical layer pipeline exceeded decode budget".into(),
                    ));
                }
                // Waiting for DuckDB to release one or more BudgetLeases via
                // duckice_release_batch (notified asynchronously on Drop).
                let notified = budget.notified();
                tokio::pin!(notified);
                // Re-check exact `wait_bytes` (not `lead_result_bytes`) after
                // registering the waiter to prevent spin-loops and lost wakeups.
                if let Some(probe) = budget.try_reserve(wait_bytes) {
                    drop(probe);
                    continue;
                }
                let deadline = tokio::time::Instant::from_std(execution.deadline());
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => {
                        task_cancel.cancel();
                        tasks.shutdown().await;
                        return Err(crate::runtime::RuntimeError::DeadlineExceeded.into());
                    }
                    _ = stream_cancel.cancelled() => {
                        task_cancel.cancel();
                        tasks.shutdown().await;
                        return Err(ReaderError::Session(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )));
                    }
                    _ = async {
                        if let Some(tok) = external_cancel {
                            tok.cancelled().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {
                        task_cancel.cancel();
                        tasks.shutdown().await;
                        return Err(ReaderError::Session(SessionError::Transport(
                            "HTTPS request cancelled".into(),
                        )));
                    }
                    _ = &mut notified => continue,
                }
            }

            if tasks.is_empty() {
                break;
            }

            let joined = tokio::select! {
                biased;
                _ = stream_cancel.cancelled() => {
                    task_cancel.cancel();
                    tasks.shutdown().await;
                    return Err(ReaderError::Session(SessionError::Transport(
                        "HTTPS request cancelled".into(),
                    )));
                }
                _ = async {
                    if let Some(tok) = external_cancel {
                        tok.cancelled().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    task_cancel.cancel();
                    tasks.shutdown().await;
                    return Err(ReaderError::Session(SessionError::Transport(
                        "HTTPS request cancelled".into(),
                    )));
                }
                Some(joined) = tasks.join_next() => joined,
            };

            let decoded = match joined
                .map_err(|e| {
                    ReaderError::Session(SessionError::Transport(redact(&format!(
                        "statistical layer task failed: {e}"
                    ))))
                })
                .and_then(|res| res)
            {
                Ok(decoded) => decoded,
                Err(err) => {
                    task_cancel.cancel();
                    tasks.shutdown().await;
                    return Err(err);
                }
            };
            stats.fetch_us = stats.fetch_us.saturating_add(decoded.fetch_us);
            stats.decode_us = stats.decode_us.saturating_add(decoded.decode_us);
            local_decode_wait_us = local_decode_wait_us.saturating_add(decoded.decode_wait_us);
            stats.fetched_bytes = stats.fetched_bytes.saturating_add(decoded.fetched_bytes);
            let var = &self.variables[decoded.var_idx];
            let lead = pending
                .get_mut(&(decoded.stat_pos, decoded.lead_pos))
                .expect("pending lead exists");
            Self::scatter_points(
                var,
                &var.spatial_points,
                decoded.samples.iter().copied(),
                0,
                &mut lead.result.values[decoded.var_idx],
                &mut lead.result.validities[decoded.var_idx],
            );
            lead.remaining_vars -= 1;
            stats.decoded_chunks += 1;
            stats.decoded_elements += decoded.samples.len();
            if !flush_ready(&mut pending, &mut next_emit, &ready_tx) {
                task_cancel.cancel();
                tasks.shutdown().await;
                return Err(ReaderError::Session(SessionError::Transport(
                    "HTTPS request cancelled".into(),
                )));
            }
            debug_assert!(rows_per_lead > 0);
        }

        stats.decode_wait_ms = local_decode_wait_us / 1000;
        stats.peak_buffer_bytes = stats.peak_buffer_bytes.max(budget.peak());
        drop(ready_tx);
        Ok(stats)
    }

    /// Decode a contiguous slice of leads into one `ColumnarResult` (used by `read_all`).
    pub(super) async fn read_statistical_window(
        &self,
        lead_range: std::ops::Range<usize>,
        window_result_bytes: u64,
        execution: &Execution,
        cancel_token: Option<&CancellationToken>,
        stats: &mut ReadStats,
    ) -> Result<ColumnarResult, ReaderError> {
        let rows_per_lead = self.spatial.latitude.len();
        let label = self.statistic_labels.first().map(String::as_str);
        let mut result = self.build_window(&self.leads[lead_range.clone()], label)?;
        let active_vars: Vec<usize> = self
            .variables
            .iter()
            .enumerate()
            .filter_map(|(idx, v)| v.projected.then_some(idx))
            .collect();
        let variable_count = active_vars.len();
        let task_count = lead_range.len() * variable_count;
        let mut next_task = 0;
        let decoder_pool = Arc::new(Mutex::new(Vec::<ReusableZstdDecoder>::new()));
        let mut tasks: JoinSet<Result<DecodedLayer, ReaderError>> = JoinSet::new();
        let budget = BudgetTracker::new(MAX_DECODE_BUFFER_BYTES.saturating_sub(window_result_bytes));
        let task_cancel = CancellationToken::new();

        let max_fetch_concurrency = self
            .transport_execution
            .as_ref()
            .map_or(MAX_STAT_FETCH_CONCURRENCY, |t| t.max_in_flight_requests());
        let mut local_decode_wait_us = 0u64;
        while next_task < task_count || !tasks.is_empty() {
            if let Err(err) = execution.check_active() {
                task_cancel.cancel();
                tasks.shutdown().await;
                return Err(err.into());
            }
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                task_cancel.cancel();
                tasks.shutdown().await;
                return Err(ReaderError::Session(SessionError::Transport(
                    "HTTPS request cancelled".into(),
                )));
            }

            while next_task < task_count && tasks.len() < max_fetch_concurrency {
                let var_idx = active_vars[next_task % variable_count];
                let local_lead_pos = next_task / variable_count;
                let lead_pos = lead_range.start + local_lead_pos;
                if matches!(
                    self.variables[var_idx].layer_sources[0][lead_pos],
                    LayerSource::Missing
                ) {
                    next_task += 1;
                    self.fill_missing_layer(
                        var_idx,
                        local_lead_pos * rows_per_lead,
                        &mut result,
                        stats,
                    )?;
                    continue;
                }
                let (use_split, task_bytes) =
                    self.task_reserved_bytes(0, var_idx, lead_pos, task_count == 1);
                let Some(reservation) = budget.try_reserve(task_bytes) else {
                    break;
                };
                next_task += 1;
                self.spawn_layer_task(
                    &mut tasks,
                    0,
                    var_idx,
                    lead_pos,
                    use_split,
                    reservation,
                    &decoder_pool,
                    execution,
                    &task_cancel,
                );
            }

            if tasks.is_empty() {
                if next_task < task_count {
                    return Err(ReaderError::Budget(
                        "statistical layer pipeline exceeded decode budget".into(),
                    ));
                }
                break;
            }

            let joined = tasks.join_next().await.expect("tasks non-empty");
            let decoded = match joined
                .map_err(|e| {
                    ReaderError::Session(SessionError::Transport(redact(&format!(
                        "statistical layer task failed: {e}"
                    ))))
                })
                .and_then(|res| res)
            {
                Ok(decoded) => decoded,
                Err(err) => {
                    task_cancel.cancel();
                    tasks.shutdown().await;
                    return Err(err);
                }
            };
            stats.fetch_us = stats.fetch_us.saturating_add(decoded.fetch_us);
            stats.decode_us = stats.decode_us.saturating_add(decoded.decode_us);
            local_decode_wait_us = local_decode_wait_us.saturating_add(decoded.decode_wait_us);
            stats.fetched_bytes = stats.fetched_bytes.saturating_add(decoded.fetched_bytes);
            let var = &self.variables[decoded.var_idx];
            let local_lead_pos = decoded.lead_pos - lead_range.start;
            Self::scatter_points(
                var,
                &var.spatial_points,
                decoded.samples.iter().copied(),
                local_lead_pos * rows_per_lead,
                &mut result.values[decoded.var_idx],
                &mut result.validities[decoded.var_idx],
            );
            stats.decoded_chunks += 1;
            stats.decoded_elements += decoded.samples.len();
        }
        stats.decode_wait_ms = local_decode_wait_us / 1000;
        stats.peak_buffer_bytes = stats
            .peak_buffer_bytes
            .max(window_result_bytes.saturating_add(budget.peak()));
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use zarrs::storage::{
        byte_range::ByteRangeIterator, store::AsyncMemoryStore, AsyncMaybeBytesIterator,
        AsyncWritableStorageTraits, StorageError, StoreKey,
    };

    #[test]
    fn task_budget_counts_every_statistical_layer_size_before_allocation() {
        let budget = crate::membership::MAX_MEMBERSHIP_BYTES;
        let entry = size_of::<LayerSource>() as u64;
        let max_entries = (budget / entry) as usize;
        let remaining = budget - (max_entries as u64) * entry;
        assert_eq!(
            reserve_layer_size_tables(budget, max_entries, 1),
            Ok(remaining)
        );
        assert_eq!(
            reserve_layer_size_tables(budget, max_entries + 1, 1),
            Err(BlockError::Budget)
        );
    }

    async fn build_48_lead_reader<S: AsyncReadableStorageTraits + 'static>(
        store: Arc<S>,
        raw_store: &AsyncMemoryStore,
    ) -> MultiReader<S> {
        let meta = serde_json::json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [1, 1, 48, 1, 2],
            "data_type": "float32",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, 1, 1, 1, 2]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "NaN",
            "codecs": [
                {"name": "bytes", "configuration": {"endian": "little"}},
                {"name": "zstd", "configuration": {"level": 1, "checksum": false}}
            ],
            "dimension_names": ["init_time", "statistic", "lead_time", "y", "x"]
        });
        raw_store
            .set(
                &StoreKey::new("wind/zarr.json").unwrap(),
                serde_json::to_vec(&meta).unwrap().into(),
            )
            .await
            .unwrap();
        let mut sources = Vec::with_capacity(48);
        for lead in 0u64..48 {
            let mut raw = Vec::with_capacity(8);
            raw.extend_from_slice(&(lead as f32).to_le_bytes());
            raw.extend_from_slice(&(lead as f32 + 0.5).to_le_bytes());
            let compressed = zstd::bulk::compress(&raw, 1).unwrap();
            let key = StoreKey::new(format!("wind/c/0/0/{lead}/0/0")).unwrap();
            sources.push(LayerSource::StoreFallback {
                key: key.clone(),
                length: compressed.len() as u64,
            });
            raw_store.set(&key, compressed.into()).await.unwrap();
        }
        let coords = vec![
            crate::array::ArrayShape {
                shape: vec![1],
                dimension_names: vec!["init_time".into()],
            },
            crate::array::ArrayShape {
                shape: vec![1],
                dimension_names: vec!["statistic".into()],
            },
            crate::array::ArrayShape {
                shape: vec![48],
                dimension_names: vec!["lead_time".into()],
            },
            crate::array::ArrayShape {
                shape: vec![1],
                dimension_names: vec!["y".into()],
            },
            crate::array::ArrayShape {
                shape: vec![2],
                dimension_names: vec!["x".into()],
            },
        ];
        let data = crate::array::open_data(store, "wind", &coords)
            .await
            .unwrap();
        let outer = crate::blocks::GridShape::new(1, 1, 1, 2);
        let scratch = crate::statistic::decode_scratch_bytes(outer, 2).unwrap();
        MultiReader {
            variables: vec![PlannedVariable {
                data: Arc::new(data),
                shape: crate::blocks::GridShape::new(1, 48, 1, 2),
                chunk_shape: outer,
                projected: true,
                statistical_layer: Some(crate::statistic::Layer::default()),
                layer_sources: vec![sources],
                decode_scratch_bytes: scratch,
                spatial_points: Arc::from([
                    StatisticalPoint {
                        byte_offset: 0,
                        row_start: 0,
                        row_end: 1,
                    },
                    StatisticalPoint {
                        byte_offset: 4,
                        row_start: 1,
                        row_end: 2,
                    },
                ]),
                blocks: crate::blocks::BlockPlan {
                    tasks: Vec::new(),
                    shards: Vec::new(),
                },
            }],
            repo_uri: "https://example.test/repo".into(),
            snapshot_id: "snap".into(),
            init_index: 0,
            init_micros: 0,
            leads: (0..48)
                .map(|i| crate::coordinates::LeadTimeMatch {
                    index: i,
                    seconds: (i as i64) * 3600,
                })
                .collect(),
            spatial: super::super::SpatialPlan {
                points: vec![
                    crate::blocks::GridPoint::new(0, 0),
                    crate::blocks::GridPoint::new(0, 1),
                ],
                offsets: Vec::new(),
                latitude: vec![0.0, 0.0],
                longitude: vec![-180.0, -179.9],
                entities: Vec::new(),
            },
            row_count: 96,
            region_ids: Vec::new(),
            points: Vec::new(),
            statistic_labels: vec!["mean".into()],
            statistic_indices: vec![0],
            emit_statistic_in_batch: false,
            projected_var_count: 1,
            max_decode_work_bytes: scratch,
            projected_buffer_bytes: scratch,
            session: None,
            transport_execution: None,
            tile_cache: None,
        }
    }

    #[tokio::test]
    async fn streaming_ring_prefetches_lead_25_before_batch_0_releases() {
        struct TriggerStore {
            inner: Arc<AsyncMemoryStore>,
            lead25_seen: Arc<AtomicBool>,
            lead25_notify: Arc<tokio::sync::Notify>,
        }

        #[async_trait::async_trait]
        impl AsyncReadableStorageTraits for TriggerStore {
            async fn get_partial_many<'a>(
                &'a self,
                key: &StoreKey,
                ranges: ByteRangeIterator<'a>,
            ) -> Result<AsyncMaybeBytesIterator<'a>, StorageError> {
                if key.as_str() == "wind/c/0/0/25/0/0" {
                    self.lead25_seen.store(true, Ordering::Release);
                    self.lead25_notify.notify_waiters();
                }
                self.inner.get_partial_many(key, ranges).await
            }

            async fn size_key(&self, key: &StoreKey) -> Result<Option<u64>, StorageError> {
                self.inner.size_key(key).await
            }

            fn supports_get_partial(&self) -> bool {
                self.inner.supports_get_partial()
            }
        }

        let memory = Arc::new(AsyncMemoryStore::new());
        let lead25_seen = Arc::new(AtomicBool::new(false));
        let lead25_notify = Arc::new(tokio::sync::Notify::new());
        let wrapped = Arc::new(TriggerStore {
            inner: Arc::clone(&memory),
            lead25_seen: Arc::clone(&lead25_seen),
            lead25_notify: Arc::clone(&lead25_notify),
        });
        let reader = build_48_lead_reader(wrapped, &memory).await;
        let runtime = crate::runtime::DatabaseRuntime::new().unwrap();
        let execution = runtime.begin_execution().unwrap();
        let mut held_batch_0: Option<BudgetLease> = None;
        let mut received = Vec::new();
        let seen_flag = Arc::clone(&lead25_seen);
        let notify = Arc::clone(&lead25_notify);

        let stats: ReadStats = reader
            .read_windows::<ReaderError, _, _>(&execution, None, |window, lease| {
                let idx = received.len();
                received.push(window.values[0][0]);
                if idx == 0 {
                    // Hold batch 0's BudgetLease without releasing it.
                    held_batch_0 = lease;
                }
                let wait_for_25 = idx == 1;
                let seen_flag = Arc::clone(&seen_flag);
                let notify = Arc::clone(&notify);
                async move {
                    if wait_for_25 {
                        // Block batch 1 emission until lead 25 starts fetching,
                        // proving there is no 24-lead window barrier.
                        let notified = notify.notified();
                        tokio::pin!(notified);
                        if !seen_flag.load(Ordering::Acquire) {
                            tokio::time::timeout(std::time::Duration::from_secs(3), notified)
                                .await
                                .expect("lead 25 must start before batch 0 releases");
                        }
                    }
                    Ok(())
                }
            })
            .await
            .unwrap();

        assert!(lead25_seen.load(Ordering::Acquire));
        assert!(held_batch_0.is_some());
        drop(held_batch_0);
        assert_eq!(
            received,
            (0..48).map(|i| i as f32).collect::<Vec<_>>()
        );
        assert_eq!(stats.decoded_chunks, 48);
        assert!(stats.peak_buffer_bytes <= MAX_DECODE_BUFFER_BYTES);
        drop(execution);
        std::thread::spawn(move || runtime.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn streaming_ring_cancels_cleanly_within_sla_across_48_leads() {
        struct BlockStore {
            inner: Arc<AsyncMemoryStore>,
            entered: Arc<tokio::sync::Notify>,
            gate: Arc<tokio::sync::Notify>,
        }

        #[async_trait::async_trait]
        impl AsyncReadableStorageTraits for BlockStore {
            async fn get_partial_many<'a>(
                &'a self,
                key: &StoreKey,
                ranges: ByteRangeIterator<'a>,
            ) -> Result<AsyncMaybeBytesIterator<'a>, StorageError> {
                if key.as_str().starts_with("wind/c/") {
                    self.entered.notify_waiters();
                    self.gate.notified().await;
                }
                self.inner.get_partial_many(key, ranges).await
            }

            async fn size_key(&self, key: &StoreKey) -> Result<Option<u64>, StorageError> {
                self.inner.size_key(key).await
            }

            fn supports_get_partial(&self) -> bool {
                self.inner.supports_get_partial()
            }
        }

        let memory = Arc::new(AsyncMemoryStore::new());
        let entered = Arc::new(tokio::sync::Notify::new());
        let gate = Arc::new(tokio::sync::Notify::new());
        let wrapped = Arc::new(BlockStore {
            inner: Arc::clone(&memory),
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
        });
        let reader = build_48_lead_reader(wrapped, &memory).await;
        let runtime = crate::runtime::DatabaseRuntime::new().unwrap();
        let execution = runtime.begin_execution().unwrap();
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        let (res, elapsed) = {
            let entered_wait = entered.notified();
            tokio::pin!(entered_wait);
            let read_fut = reader.read_windows::<ReaderError, _, _>(
                &execution,
                Some(&cancel_clone),
                |_w, _l| async { Ok(()) },
            );
            tokio::pin!(read_fut);

            tokio::select! {
                _ = &mut entered_wait => {}
                _ = &mut read_fut => panic!("read exited before entering fetch barrier"),
            }

            let t0 = Instant::now();
            cancel.cancel();
            let res = tokio::time::timeout(std::time::Duration::from_secs(1), &mut read_fut)
                .await
                .expect("cancel must return within 1s");
            (res, t0.elapsed())
        };
        assert!(res.is_err());
        assert!(elapsed <= std::time::Duration::from_secs(1), "elapsed={elapsed:?}");
        gate.notify_waiters();
        drop(execution);
        assert_eq!(runtime.activity_counts(), (0, 0, 0));
        std::thread::spawn(move || runtime.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn unschedulable_task_fails_with_budget_and_wait_bytes_do_not_spin() {
        let memory = Arc::new(AsyncMemoryStore::new());
        let mut reader = build_48_lead_reader(Arc::clone(&memory), &memory).await;
        // Case A: task_bytes > MAX_DECODE_BUFFER_BYTES fails immediately with Budget.
        reader.variables[0].layer_sources[0][0] = LayerSource::StoreFallback {
            key: StoreKey::new("wind/c/0/0/0/0/0").unwrap(),
            length: MAX_DECODE_BUFFER_BYTES,
        };
        let runtime = crate::runtime::DatabaseRuntime::new().unwrap();
        let execution = runtime.begin_execution().unwrap();
        let err = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            reader.read_windows::<ReaderError, _, _>(&execution, None, |_w, _l| async { Ok(()) }),
        )
        .await
        .expect("oversized task must not deadlock");
        assert!(matches!(err, Err(ReaderError::Budget(_))), "got {err:?}");

        // Case B: task_bytes (3.5 MiB) > lead_result_bytes (< 1 KiB) with only
        // 1 MiB free must park cleanly until the held lease drops, then finish
        // without spinning or deadlocking.
        let reader = build_48_lead_reader(Arc::clone(&memory), &memory).await;
        let budget = BudgetTracker::new(MAX_DECODE_BUFFER_BYTES);
        let overhead = 4096u64;
        let _base = budget.try_reserve(overhead).unwrap();
        let held = budget
            .try_reserve(MAX_DECODE_BUFFER_BYTES - overhead - 1024 * 1024)
            .unwrap();
        let stream_cancel = CancellationToken::new();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let ring = reader.run_statistical_ring(
            Arc::clone(&budget),
            overhead,
            512,
            &execution,
            None,
            &stream_cancel,
            tx,
        );
        let releaser = async move {
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            drop(held);
        };
        let (ring_res, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(ring, releaser)
        })
        .await
        .expect("ring must resume when lease releases without spinning");
        assert!(ring_res.is_ok(), "got {ring_res:?}");
        let mut count = 0;
        while rx.try_recv().is_ok() {
            count += 1;
        }
        assert_eq!(count, 48);
        drop(execution);
        std::thread::spawn(move || runtime.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn streaming_layer_retries_transient_truncation_and_resets_decoder() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio_rustls::{
            rustls::{
                pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
                ServerConfig,
            },
            TlsAcceptor,
        };

        const LOCAL_CA: &str = "-----BEGIN CERTIFICATE-----\nMIIDQTCCAimgAwIBAgIUSLsvokvjhjK9WekLHxGaQKBqjXQwDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIxNjA2MDY0OFoXDTM2MTIx\nMzA2MDY0OFowFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEA3GBM9HHa+5zJ4QKf0dBdPbQ1yH3qSmlaTDQnLE0Wsk5K\n7C2lCounYwRrO0WwOKYpIs34kQEcLR876c+4q4BzpG/l4zPOSydKcmHCsqWWgzss\nB5F+Yxozx//TYF1SS0e4w/bJv1nE0gXsjI0Bhly2HAtMhQFRf5OnNpR2iDkMvfLX\n9Cm8vQvPwbKmkN/xY9NpS7obV3Tv5D1B537njjYCP8QG0rcz9ROPsEbu/eVlK8OW\nJg2760qvPuk9RjqCIs6Xz0R/mQJucs1xmIKDofjohpHO3y30C2ZkziPZNxxVBTF9\naZmNr/Zh3TaH+/n96IjJ+phwgRPdNvqTlUcE/5DdDQIDAQABo4GKMIGHMB0GA1Ud\nDgQWBBSOds6XVyEztTlLlCITvPiTyUKhVzAfBgNVHSMEGDAWgBSOds6XVyEztTlL\nlCITvPiTyUKhVzAPBgNVHREECDAGhwR/AAABMA8GA1UdEwEB/wQFMAMBAf8wDgYD\nVR0PAQH/BAQDAgKkMBMGA1UdJQQMMAoGCCsGAQUFBwMBMA0GCSqGSIb3DQEBCwUA\nA4IBAQCBCtct/clGAN+Gb/Q95slDPmFswPL1ZH7fQn0LTU/ibz0im3DrPINu4mL3\nQ2YwDlPTEy2+MIBVWdR8hcWgUdZJlvbzRWEBPSCh3zpgm3siMgk/1GCFvvHiK5+L\n1kC9mI7W35/mgOZf8jbVl8bV+VoRxn7g+okhttEJCoeScmLzP18BRDDs/a6MaF0z\nGxxgCbP+r8CSLsficJE+SXQCRjmsuOVwlZIU55781lvt2jZn2LWMQL9pAUp0il/e\ntvGY2U7bet4WKZqbjoDL3uvecFGGmViAA5aqz+zOyqIfnjMnejnz9eHt5W70p3mn\n4LMhk1PCNxJLDGxjoWAsN5FAPXmq\n-----END CERTIFICATE-----\n";
        const LOCAL_SERVER_CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIDPjCCAiagAwIBAgIUSsI08VNR0cb5IJGgfzIuudKz3P4wDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIxNjA2MTkwOVoXDTM2MTIx\nMzA2MTkwOVowFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEArGtOmHmF1dRLG6U6IH5ez7mYOTinMo6xl3JYIjJrp5Ws\nOz2HY6UpRY+ZCRDAcXW6NFABRuC6wq3XDtBvSVSUp+5NvUAlTIK4Zd5U1hcLuCMV\nWbncj3VlsE9K/cj6/EmT6OFsJRrtrL56TceF1e1L2sQT/U0hEXJiJhb0pPBemSQ0\ntu7wG/wR753n4GF7p3z2iOyaHhB6mEx6lltX2kjR/lBr6lD2Vnek5OAQCyIg7E+M\nutaDwdnogme1lmXGek7fdPYy3xsHdqHRlKrul/a6911KP7a0oZYEBEh5DWgWRpXO\nm+TXVXi9WjcH5tXNmAPBXghSRPuGNGZeuR5jgcStkwIDAQABo4GHMIGEMA8GA1Ud\nEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCBaAwEwYDVR0l\nBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFAf1nqo9Uom1ny4ugmO9ZwLvrjrPMB8G\nA1UdIwQYMBaAFI52zpdXITO1OUuUIhO8+JPJQqFXMA0GCSqGSIb3DQEBCwUAA4IB\nAQCmBdNX4cGqg+fMS9uN0766kP7cmsXCEEuxCFCT4lXU6w+JyIziyQO0H0fbH/1X\nlgLrScTqtGBwPS6eGUy3951Y8aY3x3wXC8ym1/mpbzkMvKMjCk1HPf4L1NEWuIx/\ndRIdOkDZMh3c0cQZ2g3bidOu3O3hQPtYMoWluycXK8znvPVX5asCy0BXiJ+WZtjh\nQaE7c3d00X7i8lGaYJcSwotCPXpDlSh9Z6+1wKgh4bHbWS2le0qqgmNjs9jel7l1\n44NoXUoOE/7fBsKAaqOMMZqPdiEZ69WI1AqwPsIcYog4JTqRbabUrQzH5G3y5t2b\nOVZgV+erCUTgU69sUFXDUpgD\n-----END CERTIFICATE-----\n";
        const LOCAL_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCsa06YeYXV1Esb\npTogfl7PuZg5OKcyjrGXclgiMmunlaw7PYdjpSlFj5kJEMBxdbo0UAFG4LrCrdcO\n0G9JVJSn7k29QCVMgrhl3lTWFwu4IxVZudyPdWWwT0r9yPr8SZPo4WwlGu2svnpN\nx4XV7UvaxBP9TSERcmImFvSk8F6ZJDS27vAb/BHvnefgYXunfPaI7JoeEHqYTHqW\nW1faSNH+UGvqUPZWd6Tk4BALIiDsT4y61oPB2eiCZ7WWZcZ6Tt909jLfGwd2odGU\nqu6X9rr3XUo/trShlgQESHkNaBZGlc6b5NdVeL1aNwfm1c2YA8FeCFJE+4Y0Zl65\nHmOBxK2TAgMBAAECggEAGykC23/2djBCmJtBedGOS+NCOG6qiotHLG0wYaABrLIm\nIbrX3fmBc9oNUwvsKgilNA0PoRj7h86XRwJ3KrJZLHmcjghRwn4BCthSvYV/LMV8\nsoKrB3+IbOqWDJOhUyagAcT+InuIdHgY5LGzwnbmm70xd5WzyioeOJPQe+mlbTKw\nBkQuR9BBHOFt3Dw5lfrj7HeJdlM+j7IIkgffSB/JfVkeGTWEBd7RFQ3/SCyXhRGC\neTJDn9G5mXkwEitN76UMVAx6svRZUYkq1adEP4SxyIPW61UsGhzJ5/uFAFXTd7mA\nFZbJpj1isy//uy3+mnAQ4h/APdtdUi4wIJ9vpuZ42QKBgQDn5x+jFp3bYZLD+iD4\nZzYXHq+NSjSx5W2p/0PTTc/hJ/g3LsdoM5F9napX8OO4cQvDRyAI0bYTOJrNb0zF\nA8d9WldyefAjqUlIGaBjERVJOIzkiVnOgatTvz8grQMx29NtKWvOW9SIQH36ximT\n19VHgIE3kTIPDZgxtjbzJ9H6pQKBgQC+VdniUWROjBAU0poiiUKifteKI/YdBQSE\nS5j+ZRnJRhl/tBly39nScPM8vVCGrTbaorf49u8eu7VYFmqPzSFGyHq6KQhdeCFF\nX/n5e90fQXsZnPfUnFP2FpjSxZR7u8xHkJJdIwcErGpHvoXxnNZBZ72uvGSmv8J0\nn2UKAy/p1wKBgGXlC+Wg/mNykAZEVVBQKVgnR4ORY233HSRg4PBrdDe+VDYK+9sx\nLXBAYqSZV7WnFkALdGvrmVEAwiQaD2VRr8nIdDv8kCNbMrPXbr2Yt/2gN2gDYc52\n80ys75Pv8UNrD48bcB8QAmaLz87sW0B2yWPNdvlvdstecc0F/0b/7CdxAoGAROou\nvsv7hpkeBXwPhOuv7cgBYKoOpYk4jnIUzh9rC75O4zchc79rTc/JsjdVnb2/u7/o\n3sMB513NljxfjvuVzdwu25KZzcX+PfE3QEbB1FxQJwD3lsqXd+XMpZwWXAquN0c4\nR3K0StPmk11/f/DqfroCKu9Zfiq2TKWd3tcylPcCgYEAgOzMuVPxtvQRG1GcclBZ\nRvVsz5f5tZOEB94iL6KNZCc3bGCWSJJPSBSOa3aQ98wgWKDqxicrunnRXfm6SsDa\nxClhUpggufAnqcFLb0MiCSBAXqBI9JavKjAzGXPlkK2o6EvlwfcP5JbBW13oE1Qi\nnLJa03efVIE5uwfl05POYjE=\n-----END PRIVATE KEY-----\n";

        let mut raw = Vec::with_capacity(8);
        raw.extend_from_slice(&42.5f32.to_le_bytes());
        raw.extend_from_slice(&99.0f32.to_le_bytes());
        let compressed = Arc::new(zstd::bulk::compress(&raw, 1).unwrap());
        let total = compressed.len();
        let half = (total / 2).max(1);

        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let payload = Arc::clone(&compressed);
        let server = tokio::spawn(async move {
            // Attempt 0: partial truncated stream; Attempt 1: full valid payload.
            for attempt in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut req = Vec::new();
                while !req.ends_with(b"\r\n\r\n") {
                    req.push(stream.read_u8().await.unwrap());
                }
                let header = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{total}\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n",
                    total - 1
                );
                stream.write_all(header.as_bytes()).await.unwrap();
                if attempt == 0 {
                    stream.write_all(&payload[..half]).await.unwrap();
                } else {
                    stream.write_all(&payload).await.unwrap();
                }
                let _ = stream.shutdown().await;
            }
        });

        let transport = crate::transport::TransportRuntime::new(
            crate::transport::TransportConfig {
                test_mode: false,
                trusted_ca_pem: Some(LOCAL_CA.as_bytes().to_vec()),
                ..crate::transport::TransportConfig::default()
            },
        )
        .unwrap();
        let texec = transport
            .start_execution_with_options(crate::transport::ExecutionOptions {
                request_timeout: std::time::Duration::from_secs(5),
                execution_timeout: std::time::Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 2,
            })
            .unwrap();
        let db_rt = crate::runtime::DatabaseRuntime::new().unwrap();
        let exec = db_rt.begin_execution().unwrap();
        let shape = crate::blocks::GridShape::new(1, 1, 1, 2);
        let budget = BudgetTracker::new(MAX_DECODE_BUFFER_BYTES);
        let lease = budget
            .try_reserve(crate::statistic::decode_scratch_bytes(shape, 2).unwrap())
            .unwrap();
        let pool = Arc::new(Mutex::new(Vec::<ReusableZstdDecoder>::new()));
        let points: Arc<[StatisticalPoint]> = Arc::from([
            StatisticalPoint {
                byte_offset: 0,
                row_start: 0,
                row_end: 1,
            },
            StatisticalPoint {
                byte_offset: 4,
                row_start: 1,
                row_end: 2,
            },
        ]);
        let url = format!("https://{address}/chunks/a.zarr/c/0");
        let range = 0..(total as u64);
        let (samples, _counters) = decode_wn3_stream_with_retry(
            || crate::transport::open_wn3_range_for_test(&url, &range, None, &texec),
            Wn3StreamDecodeCtx {
                layer: crate::statistic::Layer::default(),
                name: "wind".into(),
                shape,
                points,
                pool,
                tile_cache: None,
                tile_key: None,
                reservation: lease,
                exec: exec.clone(),
                cancel: CancellationToken::new(),
                texec: texec.clone(),
                large_window_reserved: Arc::new(AtomicBool::new(false)),
            },
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(samples, vec![42.5, 99.0]);
        assert_eq!(texec.stats_snapshot().request_retry_count, 1);
        assert_eq!(transport.active_requests(), 0);
        drop(exec);
        std::thread::spawn(move || db_rt.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn streaming_large_window_retry_does_not_double_charge_budget() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio_rustls::{
            rustls::{
                pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
                ServerConfig,
            },
            TlsAcceptor,
        };

        const LOCAL_CA: &str = "-----BEGIN CERTIFICATE-----\nMIIDQTCCAimgAwIBAgIUSLsvokvjhjK9WekLHxGaQKBqjXQwDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIxNjA2MDY0OFoXDTM2MTIx\nMzA2MDY0OFowFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEA3GBM9HHa+5zJ4QKf0dBdPbQ1yH3qSmlaTDQnLE0Wsk5K\n7C2lCounYwRrO0WwOKYpIs34kQEcLR876c+4q4BzpG/l4zPOSydKcmHCsqWWgzss\nB5F+Yxozx//TYF1SS0e4w/bJv1nE0gXsjI0Bhly2HAtMhQFRf5OnNpR2iDkMvfLX\n9Cm8vQvPwbKmkN/xY9NpS7obV3Tv5D1B537njjYCP8QG0rcz9ROPsEbu/eVlK8OW\nJg2760qvPuk9RjqCIs6Xz0R/mQJucs1xmIKDofjohpHO3y30C2ZkziPZNxxVBTF9\naZmNr/Zh3TaH+/n96IjJ+phwgRPdNvqTlUcE/5DdDQIDAQABo4GKMIGHMB0GA1Ud\nDgQWBBSOds6XVyEztTlLlCITvPiTyUKhVzAfBgNVHSMEGDAWgBSOds6XVyEztTlL\nlCITvPiTyUKhVzAPBgNVHREECDAGhwR/AAABMA8GA1UdEwEB/wQFMAMBAf8wDgYD\nVR0PAQH/BAQDAgKkMBMGA1UdJQQMMAoGCCsGAQUFBwMBMA0GCSqGSIb3DQEBCwUA\nA4IBAQCBCtct/clGAN+Gb/Q95slDPmFswPL1ZH7fQn0LTU/ibz0im3DrPINu4mL3\nQ2YwDlPTEy2+MIBVWdR8hcWgUdZJlvbzRWEBPSCh3zpgm3siMgk/1GCFvvHiK5+L\n1kC9mI7W35/mgOZf8jbVl8bV+VoRxn7g+okhttEJCoeScmLzP18BRDDs/a6MaF0z\nGxxgCbP+r8CSLsficJE+SXQCRjmsuOVwlZIU55781lvt2jZn2LWMQL9pAUp0il/e\ntvGY2U7bet4WKZqbjoDL3uvecFGGmViAA5aqz+zOyqIfnjMnejnz9eHt5W70p3mn\n4LMhk1PCNxJLDGxjoWAsN5FAPXmq\n-----END CERTIFICATE-----\n";
        const LOCAL_SERVER_CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIDPjCCAiagAwIBAgIUSsI08VNR0cb5IJGgfzIuudKz3P4wDQYJKoZIhvcNAQEL\nBQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIxNjA2MTkwOVoXDTM2MTIx\nMzA2MTkwOVowFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF\nAAOCAQ8AMIIBCgKCAQEArGtOmHmF1dRLG6U6IH5ez7mYOTinMo6xl3JYIjJrp5Ws\nOz2HY6UpRY+ZCRDAcXW6NFABRuC6wq3XDtBvSVSUp+5NvUAlTIK4Zd5U1hcLuCMV\nWbncj3VlsE9K/cj6/EmT6OFsJRrtrL56TceF1e1L2sQT/U0hEXJiJhb0pPBemSQ0\ntu7wG/wR753n4GF7p3z2iOyaHhB6mEx6lltX2kjR/lBr6lD2Vnek5OAQCyIg7E+M\nutaDwdnogme1lmXGek7fdPYy3xsHdqHRlKrul/a6911KP7a0oZYEBEh5DWgWRpXO\nm+TXVXi9WjcH5tXNmAPBXghSRPuGNGZeuR5jgcStkwIDAQABo4GHMIGEMA8GA1Ud\nEQQIMAaHBH8AAAEwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCBaAwEwYDVR0l\nBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFAf1nqo9Uom1ny4ugmO9ZwLvrjrPMB8G\nA1UdIwQYMBaAFI52zpdXITO1OUuUIhO8+JPJQqFXMA0GCSqGSIb3DQEBCwUAA4IB\nAQCmBdNX4cGqg+fMS9uN0766kP7cmsXCEEuxCFCT4lXU6w+JyIziyQO0H0fbH/1X\nlgLrScTqtGBwPS6eGUy3951Y8aY3x3wXC8ym1/mpbzkMvKMjCk1HPf4L1NEWuIx/\ndRIdOkDZMh3c0cQZ2g3bidOu3O3hQPtYMoWluycXK8znvPVX5asCy0BXiJ+WZtjh\nQaE7c3d00X7i8lGaYJcSwotCPXpDlSh9Z6+1wKgh4bHbWS2le0qqgmNjs9jel7l1\n44NoXUoOE/7fBsKAaqOMMZqPdiEZ69WI1AqwPsIcYog4JTqRbabUrQzH5G3y5t2b\nOVZgV+erCUTgU69sUFXDUpgD\n-----END CERTIFICATE-----\n";
        const LOCAL_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCsa06YeYXV1Esb\npTogfl7PuZg5OKcyjrGXclgiMmunlaw7PYdjpSlFj5kJEMBxdbo0UAFG4LrCrdcO\n0G9JVJSn7k29QCVMgrhl3lTWFwu4IxVZudyPdWWwT0r9yPr8SZPo4WwlGu2svnpN\nx4XV7UvaxBP9TSERcmImFvSk8F6ZJDS27vAb/BHvnefgYXunfPaI7JoeEHqYTHqW\nW1faSNH+UGvqUPZWd6Tk4BALIiDsT4y61oPB2eiCZ7WWZcZ6Tt909jLfGwd2odGU\nqu6X9rr3XUo/trShlgQESHkNaBZGlc6b5NdVeL1aNwfm1c2YA8FeCFJE+4Y0Zl65\nHmOBxK2TAgMBAAECggEAGykC23/2djBCmJtBedGOS+NCOG6qiotHLG0wYaABrLIm\nIbrX3fmBc9oNUwvsKgilNA0PoRj7h86XRwJ3KrJZLHmcjghRwn4BCthSvYV/LMV8\nsoKrB3+IbOqWDJOhUyagAcT+InuIdHgY5LGzwnbmm70xd5WzyioeOJPQe+mlbTKw\nBkQuR9BBHOFt3Dw5lfrj7HeJdlM+j7IIkgffSB/JfVkeGTWEBd7RFQ3/SCyXhRGC\neTJDn9G5mXkwEitN76UMVAx6svRZUYkq1adEP4SxyIPW61UsGhzJ5/uFAFXTd7mA\nFZbJpj1isy//uy3+mnAQ4h/APdtdUi4wIJ9vpuZ42QKBgQDn5x+jFp3bYZLD+iD4\nZzYXHq+NSjSx5W2p/0PTTc/hJ/g3LsdoM5F9napX8OO4cQvDRyAI0bYTOJrNb0zF\nA8d9WldyefAjqUlIGaBjERVJOIzkiVnOgatTvz8grQMx29NtKWvOW9SIQH36ximT\n19VHgIE3kTIPDZgxtjbzJ9H6pQKBgQC+VdniUWROjBAU0poiiUKifteKI/YdBQSE\nS5j+ZRnJRhl/tBly39nScPM8vVCGrTbaorf49u8eu7VYFmqPzSFGyHq6KQhdeCFF\nX/n5e90fQXsZnPfUnFP2FpjSxZR7u8xHkJJdIwcErGpHvoXxnNZBZ72uvGSmv8J0\nn2UKAy/p1wKBgGXlC+Wg/mNykAZEVVBQKVgnR4ORY233HSRg4PBrdDe+VDYK+9sx\nLXBAYqSZV7WnFkALdGvrmVEAwiQaD2VRr8nIdDv8kCNbMrPXbr2Yt/2gN2gDYc52\n80ys75Pv8UNrD48bcB8QAmaLz87sW0B2yWPNdvlvdstecc0F/0b/7CdxAoGAROou\nvsv7hpkeBXwPhOuv7cgBYKoOpYk4jnIUzh9rC75O4zchc79rTc/JsjdVnb2/u7/o\n3sMB513NljxfjvuVzdwu25KZzcX+PfE3QEbB1FxQJwD3lsqXd+XMpZwWXAquN0c4\nR3K0StPmk11/f/DqfroCKu9Zfiq2TKWd3tcylPcCgYEAgOzMuVPxtvQRG1GcclBZ\nRvVsz5f5tZOEB94iL6KNZCc3bGCWSJJPSBSOa3aQ98wgWKDqxicrunnRXfm6SsDa\nxClhUpggufAnqcFLb0MiCSBAXqBI9JavKjAzGXPlkK2o6EvlwfcP5JbBW13oE1Qi\nnLJa03efVIE5uwfl05POYjE=\n-----END PRIVATE KEY-----\n";

        // Build a >300 KiB incompressible-ish payload with windowLog=22 (4 MiB > 2 MiB)
        // so the first coalesced flush (>256 KiB) triggers `on_large_window` BEFORE
        // the stream truncates, then retries with a budget that fits only ONE +6 MiB charge.
        let n_floats = 100_000usize;
        let mut raw = Vec::with_capacity(n_floats * 4);
        for i in 0..n_floats {
            let v = if i == 0 {
                12.5f32
            } else if i == n_floats - 1 {
                -7.25f32
            } else {
                // Pseudo-random bits keep compressed size > FEED_COALESCE_BYTES.
                f32::from_bits(((i as u32).wrapping_mul(2_654_435_761)) & 0x3fff_ffff)
            };
            raw.extend_from_slice(&v.to_le_bytes());
        }
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        encoder.window_log(22).unwrap();
        std::io::Write::write_all(&mut encoder, &raw).unwrap();
        let compressed = Arc::new(encoder.finish().unwrap());
        assert!(
            compressed.len() > FEED_COALESCE_BYTES + 1024,
            "compressed payload must exceed coalesce threshold: {}",
            compressed.len()
        );
        let total = compressed.len();
        let cut = FEED_COALESCE_BYTES + 1024;

        let cert = CertificateDer::from_pem_slice(LOCAL_SERVER_CERT.as_bytes()).unwrap();
        let key = PrivateKeyDer::from_pem_slice(LOCAL_KEY.as_bytes()).unwrap();
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let payload = Arc::clone(&compressed);
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(stream).await.unwrap();
                let mut req = Vec::new();
                while !req.ends_with(b"\r\n\r\n") {
                    req.push(stream.read_u8().await.unwrap());
                }
                let header = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{total}\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n",
                    total - 1
                );
                stream.write_all(header.as_bytes()).await.unwrap();
                if attempt == 0 {
                    stream.write_all(&payload[..cut]).await.unwrap();
                } else {
                    stream.write_all(&payload).await.unwrap();
                }
                let _ = stream.shutdown().await;
            }
        });

        let transport = crate::transport::TransportRuntime::new(
            crate::transport::TransportConfig {
                test_mode: false,
                trusted_ca_pem: Some(LOCAL_CA.as_bytes().to_vec()),
                ..crate::transport::TransportConfig::default()
            },
        )
        .unwrap();
        let texec = transport
            .start_execution_with_options(crate::transport::ExecutionOptions {
                request_timeout: std::time::Duration::from_secs(5),
                execution_timeout: std::time::Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 2,
            })
            .unwrap();
        let db_rt = crate::runtime::DatabaseRuntime::new().unwrap();
        let exec = db_rt.begin_execution().unwrap();
        let shape = crate::blocks::GridShape::new(1, 1, 1, n_floats as u64);
        let scratch = crate::statistic::decode_scratch_bytes(shape, 2).unwrap();
        // Exact budget for scratch + ONE large-window charge (a second +6 MiB charge fails).
        let budget = BudgetTracker::new(scratch + LARGE_WINDOW_EXTRA_BYTES);
        let lease = budget.try_reserve(scratch).unwrap();
        let pool = Arc::new(Mutex::new(Vec::<ReusableZstdDecoder>::new()));
        let points: Arc<[StatisticalPoint]> = Arc::from([
            StatisticalPoint {
                byte_offset: 0,
                row_start: 0,
                row_end: 1,
            },
            StatisticalPoint {
                byte_offset: (n_floats - 1) * 4,
                row_start: 1,
                row_end: 2,
            },
        ]);
        let url = format!("https://{address}/chunks/a.zarr/c/0");
        let range = 0..(total as u64);
        let (samples, _counters) = decode_wn3_stream_with_retry(
            || crate::transport::open_wn3_range_for_test(&url, &range, None, &texec),
            Wn3StreamDecodeCtx {
                layer: crate::statistic::Layer::default(),
                name: "wind".into(),
                shape,
                points,
                pool,
                tile_cache: None,
                tile_key: None,
                reservation: lease,
                exec: exec.clone(),
                cancel: CancellationToken::new(),
                texec: texec.clone(),
                large_window_reserved: Arc::new(AtomicBool::new(false)),
            },
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(samples, vec![12.5, -7.25]);
        assert_eq!(texec.stats_snapshot().request_retry_count, 1);
        assert_eq!(transport.active_requests(), 0);
        drop(exec);
        std::thread::spawn(move || db_rt.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn native_ref_fetch_retries_mid_stream_timeout_and_respects_test_mode() {
        let db_rt = crate::runtime::DatabaseRuntime::new().unwrap();
        let exec = db_rt.begin_execution().unwrap();
        let cancel = CancellationToken::new();

        // Production mode (test_mode = false): retries mid-stream timeout and records retry.
        let prod_transport = crate::transport::TransportRuntime::new(
            crate::transport::TransportConfig::default(),
        )
        .unwrap();
        let prod_texec = prod_transport
            .start_execution_with_options(crate::transport::ExecutionOptions {
                request_timeout: std::time::Duration::from_secs(5),
                execution_timeout: std::time::Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 2,
            })
            .unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (bytes, _us) = fetch_native_layer_with_retry(
            || {
                let calls = Arc::clone(&calls);
                async move {
                    let n = calls.fetch_add(1, Ordering::AcqRel);
                    if n == 0 {
                        let msg = "reading wind layer failed: HTTPS request timed out";
                        assert!(is_retryable_native_stream_error(msg));
                        Err(NativeFetchError::Retryable(
                            SessionError::Transport(msg.into()).into(),
                        ))
                    } else {
                        Ok(Bytes::from_static(b"abcd"))
                    }
                }
            },
            4,
            &exec,
            &cancel,
            Some(&prod_texec),
        )
        .await
        .unwrap();
        assert_eq!(&bytes[..], b"abcd");
        assert_eq!(calls.load(Ordering::Acquire), 2);
        assert_eq!(prod_texec.stats_snapshot().request_retry_count, 1);

        // Measurement/test mode (test_mode = true): zero retries.
        let test_transport = crate::transport::TransportRuntime::new(
            crate::transport::TransportConfig {
                test_mode: true,
                ..crate::transport::TransportConfig::default()
            },
        )
        .unwrap();
        let test_texec = test_transport
            .start_execution_with_options(crate::transport::ExecutionOptions {
                request_timeout: std::time::Duration::from_secs(5),
                execution_timeout: std::time::Duration::from_secs(10),
                max_in_flight_requests: 2,
                request_max_retries: 2,
            })
            .unwrap();
        let calls_test = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let err = fetch_native_layer_with_retry(
            || {
                let calls_test = Arc::clone(&calls_test);
                async move {
                    calls_test.fetch_add(1, Ordering::AcqRel);
                    Err(NativeFetchError::Retryable(
                        SessionError::Transport("HTTPS request timed out".into()).into(),
                    ))
                }
            },
            4,
            &exec,
            &cancel,
            Some(&test_texec),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ReaderError::Session(SessionError::Transport(_))));
        assert_eq!(calls_test.load(Ordering::Acquire), 1);
        assert_eq!(test_texec.stats_snapshot().request_retry_count, 0);

        // Already-exhausted object_store RetryError must not be re-retried by NativeRef.
        assert!(!is_retryable_native_stream_error(
            "Generic HTTP error: HTTPS request timed out after 2 retries, max_retries: 2"
        ));

        drop(exec);
        std::thread::spawn(move || db_rt.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn max_in_flight_requests_bounds_statistical_ring_task_concurrency() {
        struct CountingStore {
            inner: Arc<AsyncMemoryStore>,
            active: Arc<std::sync::atomic::AtomicUsize>,
            peak: Arc<std::sync::atomic::AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl AsyncReadableStorageTraits for CountingStore {
            async fn get_partial_many<'a>(
                &'a self,
                key: &StoreKey,
                ranges: ByteRangeIterator<'a>,
            ) -> Result<AsyncMaybeBytesIterator<'a>, StorageError> {
                let now = self.active.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak.fetch_max(now, Ordering::AcqRel);
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                let res = self.inner.get_partial_many(key, ranges).await;
                self.active.fetch_sub(1, Ordering::AcqRel);
                res
            }

            async fn size_key(&self, key: &StoreKey) -> Result<Option<u64>, StorageError> {
                self.inner.size_key(key).await
            }

            fn supports_get_partial(&self) -> bool {
                self.inner.supports_get_partial()
            }
        }

        let memory = Arc::new(AsyncMemoryStore::new());
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let wrapped = Arc::new(CountingStore {
            inner: Arc::clone(&memory),
            active: Arc::clone(&active),
            peak: Arc::clone(&peak),
        });
        let mut reader = build_48_lead_reader(wrapped, &memory).await;
        let transport = crate::transport::TransportRuntime::new(
            crate::transport::TransportConfig {
                test_mode: true,
                ..crate::transport::TransportConfig::default()
            },
        )
        .unwrap();
        let texec = transport
            .start_execution_with_options(crate::transport::ExecutionOptions {
                request_timeout: std::time::Duration::from_secs(5),
                execution_timeout: std::time::Duration::from_secs(15),
                max_in_flight_requests: 2,
                request_max_retries: 0,
            })
            .unwrap();
        reader.transport_execution = Some(texec);

        let runtime = crate::runtime::DatabaseRuntime::new().unwrap();
        let execution = runtime.begin_execution().unwrap();
        let stats: ReadStats = reader
            .read_windows::<ReaderError, _, _>(&execution, None, |_w, _l| async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(stats.decoded_chunks, 48);
        assert!(peak.load(Ordering::Acquire) <= 2, "peak={}", peak.load(Ordering::Acquire));
        drop(execution);
        std::thread::spawn(move || runtime.shutdown())
            .join()
            .unwrap()
            .unwrap();
    }
}
