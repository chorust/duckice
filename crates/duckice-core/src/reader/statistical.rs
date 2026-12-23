//! Planning and execution for WN3's global statistical layers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use zarrs::storage::AsyncReadableStorageTraits;

use super::{
    check_decode_budget, table_bytes, BlockError, ColumnarResult, Execution, MultiReader,
    PlannedVariable, PointSlot, ReadStats, ReaderError, MAX_DECODE_BUFFER_BYTES,
};
use crate::session::{redact, SessionError};
use crate::statistic::{LayerSource, ReusableZstdDecoder, LARGE_WINDOW_EXTRA_BYTES};

const MAX_STAT_FETCH_CONCURRENCY: usize = 8;
const MAX_WINDOW_LEADS: usize = 24;
const TARGET_WINDOW_RESULT_BYTES: u64 = 16 * 1024 * 1024;

struct StreamBudget {
    used: AtomicU64,
    peak: AtomicU64,
    ceiling: u64,
}

impl StreamBudget {
    fn new(ceiling: u64) -> Self {
        Self {
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            ceiling,
        }
    }

    fn try_reserve(self: &Arc<Self>, bytes: u64) -> Option<BudgetReservation> {
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            let next = cur.checked_add(bytes)?;
            if next > self.ceiling {
                return None;
            }
            match self
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.peak.fetch_max(next, Ordering::AcqRel);
                    return Some(BudgetReservation {
                        budget: Arc::clone(self),
                        bytes,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn peak(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }
}

struct BudgetReservation {
    budget: Arc<StreamBudget>,
    bytes: u64,
}

impl BudgetReservation {
    fn add(&mut self, extra: u64) -> Result<(), ReaderError> {
        let Some(added) = self.budget.try_reserve(extra) else {
            return Err(ReaderError::Budget(
                "zstd window exceeds decode buffer budget".into(),
            ));
        };
        self.bytes = self.bytes.saturating_add(added.bytes);
        std::mem::forget(added);
        Ok(())
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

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
    lead_count: usize,
    variable_count: usize,
) -> Result<u64, BlockError> {
    let entries = lead_count
        .checked_mul(variable_count)
        .ok_or(BlockError::Budget)?;
    remaining
        .checked_sub(table_bytes::<LayerSource>(entries)?)
        .ok_or(BlockError::Budget)
}

pub(super) fn plan_window(
    lead_count: usize,
    max_decode_work_bytes: u64,
    estimate: impl Fn(usize) -> Result<u64, ReaderError>,
) -> Result<(usize, u64), ReaderError> {
    let one_lead_bytes = estimate(1)?;
    check_decode_budget(one_lead_bytes, max_decode_work_bytes)?;
    let target = TARGET_WINDOW_RESULT_BYTES.min(MAX_DECODE_BUFFER_BYTES - max_decode_work_bytes);
    let mut lo = 1;
    let mut hi = lead_count.min(MAX_WINDOW_LEADS);
    let mut best = 1;
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        if estimate(mid)? <= target {
            best = mid;
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    Ok((
        best,
        check_decode_budget(estimate(best)?, max_decode_work_bytes)?,
    ))
}

impl<S: AsyncReadableStorageTraits + 'static> MultiReader<S> {
    fn scatter_points(
        &self,
        var: &PlannedVariable<S>,
        points: &[PointSlot],
        values: impl IntoIterator<Item = f32>,
        row_lead_base: usize,
        col_values: &mut [f32],
        col_validity: &mut [u8],
    ) -> Result<(), ReaderError> {
        for (point, value) in points.iter().zip(values) {
            if !crate::array::is_missing(value, &var.data.missing_values) {
                let point_rows =
                    self.spatial
                        .point_rows(point.source)
                        .ok_or(BlockError::PointOutOfRange {
                            point: point.source,
                            shape: var.shape,
                        })?;
                for offset in point_rows {
                    let row_idx = row_lead_base + offset;
                    col_values[row_idx] = value;
                    col_validity[row_idx / 8] |= 1 << (row_idx % 8);
                }
            }
        }
        Ok(())
    }

    /// Decode a contiguous slice of leads from statistical layers using bounded
    /// concurrent HTTP/1.1 streams into reusable streaming Zstd decoders.
    pub(super) async fn read_statistical_window(
        &self,
        lead_range: std::ops::Range<usize>,
        window_result_bytes: u64,
        execution: &Execution,
        cancel_token: Option<&CancellationToken>,
        stats: &mut ReadStats,
    ) -> Result<ColumnarResult, ReaderError> {
        let rows_per_lead = self.spatial.latitude.len();
        let mut result = self.build_window(&self.leads[lead_range.clone()])?;

        struct DecodedLayer {
            var_idx: usize,
            local_lead_pos: usize,
            fetched_bytes: u64,
            fetch_us: u64,
            decode_us: u64,
            samples: Vec<f32>,
        }

        // The planner already checked the size of this lead-by-variable table.
        let variable_count = self.variables.len();
        let task_count = lead_range.len() * variable_count;
        let mut next_task = 0;
        let decoder_pool = Arc::new(Mutex::new(Vec::<ReusableZstdDecoder>::new()));
        let mut tasks: JoinSet<Result<DecodedLayer, ReaderError>> = JoinSet::new();
        let budget = Arc::new(StreamBudget::new(
            MAX_DECODE_BUFFER_BYTES.saturating_sub(window_result_bytes),
        ));

        while next_task < task_count || !tasks.is_empty() {
            execution.check_active()?;
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                tasks.shutdown().await;
                return Err(ReaderError::Session(SessionError::Transport(
                    "HTTPS request cancelled".into(),
                )));
            }

            while next_task < task_count && tasks.len() < MAX_STAT_FETCH_CONCURRENCY {
                let var_idx = next_task % variable_count;
                let local_lead_pos = next_task / variable_count;
                let lead_pos = lead_range.start + local_lead_pos;
                let var = &self.variables[var_idx];
                let source = &var.layer_sources[lead_pos];
                if matches!(source, LayerSource::Missing) {
                    next_task += 1;
                    let fill = crate::statistic::missing_fill_value(
                        &var.data.name,
                        var.data.array.fill_value(),
                    )?;
                    if !crate::array::is_missing(fill, &var.data.missing_values) {
                        let row_lead_base = local_lead_pos * rows_per_lead;
                        self.scatter_points(
                            var,
                            &var.spatial_points,
                            std::iter::repeat_n(fill, var.spatial_points.len()),
                            row_lead_base,
                            &mut result.values[var_idx],
                            &mut result.validities[var_idx],
                        )?;
                    }
                    stats.decoded_chunks += 1;
                    stats.decoded_elements += var.spatial_points.len();
                    continue;
                }

                let use_split = match source {
                    LayerSource::Virtual { range, .. } => {
                        let len = range.end - range.start;
                        task_count == 1
                            && len > crate::transport::WN3_SPLIT_MIN_BYTES
                            && window_result_bytes
                                .saturating_add(len)
                                .saturating_add(var.decode_scratch_bytes)
                                <= MAX_DECODE_BUFFER_BYTES
                    }
                    _ => false,
                };
                let task_bytes = match source {
                    LayerSource::Virtual { range, .. } if use_split => var
                        .decode_scratch_bytes
                        .saturating_add(range.end - range.start),
                    LayerSource::Virtual { .. } | LayerSource::Inline(_) => {
                        var.decode_scratch_bytes
                    }
                    LayerSource::NativeRef { length, .. } => {
                        var.decode_scratch_bytes.saturating_add(*length)
                    }
                    #[cfg(test)]
                    LayerSource::StoreFallback { length, .. } => {
                        var.decode_scratch_bytes.saturating_add(*length)
                    }
                    LayerSource::Missing => unreachable!(),
                };
                let Some(mut reservation) = budget.try_reserve(task_bytes) else {
                    break;
                };

                next_task += 1;
                let source = source.clone();
                let (layer, _) = var.statistical_layer.expect("statistical layer");
                let name = var.data.name.clone();
                let shape = var.chunk_shape;
                let points = Arc::clone(&var.spatial_points);
                let exec = execution.clone();
                let cancel = cancel_token.cloned();
                let pool = Arc::clone(&decoder_pool);
                let session = self.session.clone();
                let transport_exec = self.transport_execution.clone();
                #[cfg(test)]
                let data = Arc::clone(&var.data);

                tasks.spawn(async move {
                    let is_cancelled = || cancel.as_ref().is_some_and(CancellationToken::is_cancelled);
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
                                let fetched_bytes = encoded.len() as u64;
                                let permit = exec.acquire_decode_permit().await?;
                                let exec_blocking = exec.clone();
                                let (samples, decode_us) = tokio::task::spawn_blocking(move || {
                                    let _permit = permit;
                                    let mut reservation = reservation;
                                    let mut decoder = DecoderGuard::acquire(pool)?;
                                    let started = Instant::now();
                                    let samples = decoder.as_mut().decode_slice(
                                        layer,
                                        &name,
                                        &encoded,
                                        shape,
                                        &points,
                                        &exec_blocking,
                                        &|| {
                                            cancel
                                                .as_ref()
                                                .is_some_and(CancellationToken::is_cancelled)
                                        },
                                        &mut || reservation.add(LARGE_WINDOW_EXTRA_BYTES),
                                    )?;
                                    Ok::<_, ReaderError>((
                                        samples,
                                        started.elapsed().as_micros() as u64,
                                    ))
                                })
                                .await
                                .map_err(|e| {
                                    ReaderError::Session(SessionError::Transport(redact(&format!(
                                        "statistical decode task failed: {e}"
                                    ))))
                                })??;
                                Ok(DecodedLayer {
                                    var_idx,
                                    local_lead_pos,
                                    fetched_bytes,
                                    fetch_us,
                                    decode_us,
                                    samples,
                                })
                            } else {
                                let mut fetch_us = 0u64;
                                let mut decode_us = 0u64;
                                let mut fetched_bytes = 0u64;
                                let open_started = Instant::now();
                                let (mut stream, _) = crate::transport::open_wn3_chunk_stream(
                                    &url,
                                    &range,
                                    checksum.as_ref(),
                                    &texec,
                                )
                                .await
                                .map_err(SessionError::from)?;
                                fetch_us =
                                    fetch_us.saturating_add(open_started.elapsed().as_micros() as u64);
                                let expected_len = stream.expected_len();
                                let mut decoder = DecoderGuard::acquire(pool)?;
                                let mut state = decoder.as_mut().begin_layer(
                                    layer,
                                    &name,
                                    shape,
                                    Some(expected_len),
                                )?;
                                loop {
                                    let read_started = Instant::now();
                                    let chunk = stream
                                        .next_chunk()
                                        .await
                                        .map_err(SessionError::from)?;
                                    fetch_us = fetch_us
                                        .saturating_add(read_started.elapsed().as_micros() as u64);
                                    let Some(chunk) = chunk else {
                                        break;
                                    };
                                    if chunk.is_empty() {
                                        continue;
                                    }
                                    fetched_bytes = fetched_bytes.saturating_add(chunk.len() as u64);
                                    let dec_started = Instant::now();
                                    decoder.as_mut().feed(
                                        &mut state,
                                        &name,
                                        &chunk,
                                        &points,
                                        &exec,
                                        &is_cancelled,
                                        &mut || reservation.add(LARGE_WINDOW_EXTRA_BYTES),
                                    )?;
                                    decode_us = decode_us
                                        .saturating_add(dec_started.elapsed().as_micros() as u64);
                                    tokio::task::yield_now().await;
                                }
                                let fin_started = Instant::now();
                                let samples = decoder.as_mut().finish(state, &name)?;
                                decode_us =
                                    decode_us.saturating_add(fin_started.elapsed().as_micros() as u64);
                                Ok(DecodedLayer {
                                    var_idx,
                                    local_lead_pos,
                                    fetched_bytes,
                                    fetch_us,
                                    decode_us,
                                    samples,
                                })
                            }
                        }
                        LayerSource::Inline(encoded) => {
                            let fetched_bytes = encoded.len() as u64;
                            let permit = exec.acquire_decode_permit().await?;
                            let exec_blocking = exec.clone();
                            let (samples, decode_us) = tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                let mut reservation = reservation;
                                let mut decoder = DecoderGuard::acquire(pool)?;
                                let started = Instant::now();
                                let samples = decoder.as_mut().decode_slice(
                                    layer,
                                    &name,
                                    &encoded,
                                    shape,
                                    &points,
                                    &exec_blocking,
                                    &|| {
                                        cancel
                                            .as_ref()
                                            .is_some_and(CancellationToken::is_cancelled)
                                    },
                                    &mut || reservation.add(LARGE_WINDOW_EXTRA_BYTES),
                                )?;
                                Ok::<_, ReaderError>((
                                    samples,
                                    started.elapsed().as_micros() as u64,
                                ))
                            })
                            .await
                            .map_err(|e| {
                                ReaderError::Session(SessionError::Transport(redact(&format!(
                                    "statistical decode task failed: {e}"
                                ))))
                            })??;
                            Ok(DecodedLayer {
                                var_idx,
                                local_lead_pos,
                                fetched_bytes,
                                fetch_us: 0,
                                decode_us,
                                samples,
                            })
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
                            let fetch_started = Instant::now();
                            let reader = session
                                .get_chunk_reader(&path, &coords, &icechunk::format::ByteRange::ALL)
                                .await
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
                            let encoded = reader.await.map_err(|e| {
                                SessionError::Transport(redact(&format!(
                                    "reading {name} layer failed: {e}"
                                )))
                            })?;
                            let fetch_us = fetch_started.elapsed().as_micros() as u64;
                            if encoded.len() as u64 != length {
                                return Err(SessionError::Transport(
                                    "statistical layer length differs from the snapshot manifest"
                                        .into(),
                                )
                                .into());
                            }
                            let fetched_bytes = encoded.len() as u64;
                            let permit = exec.acquire_decode_permit().await?;
                            let exec_blocking = exec.clone();
                            let (samples, decode_us) = tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                let mut reservation = reservation;
                                let mut decoder = DecoderGuard::acquire(pool)?;
                                let started = Instant::now();
                                let samples = decoder.as_mut().decode_slice(
                                    layer,
                                    &name,
                                    &encoded,
                                    shape,
                                    &points,
                                    &exec_blocking,
                                    &|| {
                                        cancel
                                            .as_ref()
                                            .is_some_and(CancellationToken::is_cancelled)
                                    },
                                    &mut || reservation.add(LARGE_WINDOW_EXTRA_BYTES),
                                )?;
                                Ok::<_, ReaderError>((
                                    samples,
                                    started.elapsed().as_micros() as u64,
                                ))
                            })
                            .await
                            .map_err(|e| {
                                ReaderError::Session(SessionError::Transport(redact(&format!(
                                    "statistical decode task failed: {e}"
                                ))))
                            })??;
                            Ok(DecodedLayer {
                                var_idx,
                                local_lead_pos,
                                fetched_bytes,
                                fetch_us,
                                decode_us,
                                samples,
                            })
                        }
                        #[cfg(test)]
                        LayerSource::StoreFallback { key, length } => {
                            let fetch_started = Instant::now();
                            let encoded = data
                                .array
                                .storage()
                                .get(&key)
                                .await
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
                                    "statistical layer length differs from the snapshot manifest"
                                        .into(),
                                )
                                .into());
                            }
                            let fetched_bytes = encoded.len() as u64;
                            let permit = exec.acquire_decode_permit().await?;
                            let exec_blocking = exec.clone();
                            let (samples, decode_us) = tokio::task::spawn_blocking(move || {
                                let _permit = permit;
                                let mut reservation = reservation;
                                let mut decoder = DecoderGuard::acquire(pool)?;
                                let started = Instant::now();
                                let samples = decoder.as_mut().decode_slice(
                                    layer,
                                    &name,
                                    &encoded,
                                    shape,
                                    &points,
                                    &exec_blocking,
                                    &|| {
                                        cancel
                                            .as_ref()
                                            .is_some_and(CancellationToken::is_cancelled)
                                    },
                                    &mut || reservation.add(LARGE_WINDOW_EXTRA_BYTES),
                                )?;
                                Ok::<_, ReaderError>((
                                    samples,
                                    started.elapsed().as_micros() as u64,
                                ))
                            })
                            .await
                            .map_err(|e| {
                                ReaderError::Session(SessionError::Transport(redact(&format!(
                                    "statistical decode task failed: {e}"
                                ))))
                            })??;
                            Ok(DecodedLayer {
                                var_idx,
                                local_lead_pos,
                                fetched_bytes,
                                fetch_us,
                                decode_us,
                                samples,
                            })
                        }
                        LayerSource::Missing => unreachable!(),
                    }
                });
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
                    tasks.shutdown().await;
                    return Err(err);
                }
            };
            stats.fetch_us = stats.fetch_us.saturating_add(decoded.fetch_us);
            stats.decode_us = stats.decode_us.saturating_add(decoded.decode_us);
            stats.fetched_bytes = stats.fetched_bytes.saturating_add(decoded.fetched_bytes);
            let var = &self.variables[decoded.var_idx];
            let row_lead_base = decoded.local_lead_pos * rows_per_lead;
            self.scatter_points(
                var,
                &var.spatial_points,
                decoded.samples.iter().copied(),
                row_lead_base,
                &mut result.values[decoded.var_idx],
                &mut result.validities[decoded.var_idx],
            )?;
            stats.decoded_chunks += 1;
            stats.decoded_elements += decoded.samples.len();
        }
        stats.peak_buffer_bytes = stats
            .peak_buffer_bytes
            .max(window_result_bytes.saturating_add(budget.peak()));

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_budget_counts_every_statistical_layer_size_before_allocation() {
        let budget = crate::membership::MAX_MEMBERSHIP_BYTES;
        let entry = size_of::<LayerSource>() as u64;
        let max_entries = (budget / entry) as usize;
        let remaining = budget - (max_entries as u64) * entry;
        assert_eq!(reserve_layer_size_tables(budget, max_entries, 1), Ok(remaining));
        assert_eq!(
            reserve_layer_size_tables(budget, max_entries + 1, 1),
            Err(BlockError::Budget)
        );
    }

    #[test]
    fn statistical_windows_respect_lead_and_byte_limits() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(
            plan_window(360, 32 * MIB, |n| Ok(n as u64 * 512)),
            Ok((24, 32 * MIB + 24 * 512))
        );
        assert_eq!(
            plan_window(24, 32 * MIB, |n| Ok(n as u64 * MIB)),
            Ok((16, 48 * MIB))
        );
        assert_eq!(
            plan_window(24, 108 * MIB, |n| Ok(n as u64 * 20 * MIB)),
            Ok((1, 128 * MIB))
        );
        assert!(matches!(
            plan_window(24, 109 * MIB, |n| Ok(n as u64 * 20 * MIB)),
            Err(ReaderError::Budget(_))
        ));
    }
}
