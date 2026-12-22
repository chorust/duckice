//! Planning and execution for WN3's global statistical layers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use zarrs::storage::AsyncReadableStorageTraits;

use super::{
    check_decode_budget, table_bytes, BlockError, ColumnarResult, Execution, MultiReader,
    PlannedVariable, PointSlot, ReadStats, ReaderError, MAX_DECODE_BUFFER_BYTES,
};
use crate::session::{redact, SessionError};

const MAX_STAT_FETCH_CONCURRENCY: usize = 8;
const MAX_WINDOW_LEADS: usize = 24;
const TARGET_WINDOW_RESULT_BYTES: u64 = 16 * 1024 * 1024;

pub(super) fn reserve_layer_size_tables(
    remaining: u64,
    lead_count: usize,
    variable_count: usize,
) -> Result<u64, BlockError> {
    let entries = lead_count
        .checked_mul(variable_count)
        .ok_or(BlockError::Budget)?;
    remaining
        .checked_sub(table_bytes::<u64>(entries)?)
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
    /// concurrent HTTP fetches and blocking Zstd decode tasks.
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

        struct FetchedLayer {
            var_idx: usize,
            local_lead_pos: usize,
            actual_size: u64,
            scratch_bytes: u64,
            encoded: bytes::Bytes,
        }
        struct DecodedLayer {
            var_idx: usize,
            local_lead_pos: usize,
            actual_size: u64,
            scratch_bytes: u64,
            decode_us: u64,
            samples: Vec<f32>,
        }

        // The planner already checked the size of this lead-by-variable table.
        let variable_count = self.variables.len();
        let task_count = lead_range.len() * variable_count;
        let mut next_task = 0;
        let max_scratch = self
            .variables
            .iter()
            .map(|v| v.decode_scratch_bytes)
            .max()
            .unwrap_or(0);
        let mut ready: VecDeque<FetchedLayer> = VecDeque::new();
        let mut fetches: JoinSet<
            Result<(usize, usize, u64, u64, Option<bytes::Bytes>), ReaderError>,
        > = JoinSet::new();
        let mut decodes: JoinSet<Result<DecodedLayer, ReaderError>> = JoinSet::new();
        let mut in_flight_compressed_bytes = 0u64;
        let mut active_decode_scratch_bytes = 0u64;
        let mut peak_bytes = window_result_bytes;

        while next_task < task_count
            || !fetches.is_empty()
            || !ready.is_empty()
            || !decodes.is_empty()
        {
            execution.check_active()?;
            if cancel_token.is_some_and(CancellationToken::is_cancelled) {
                return Err(ReaderError::Session(SessionError::Transport(
                    "HTTPS request cancelled".into(),
                )));
            }

            while decodes.len() < crate::runtime::MAX_DECODE_TASKS {
                let Some(next) = ready.front() else {
                    break;
                };
                let needed = window_result_bytes
                    .saturating_add(in_flight_compressed_bytes)
                    .saturating_add(active_decode_scratch_bytes)
                    .saturating_add(next.scratch_bytes);
                if needed > MAX_DECODE_BUFFER_BYTES {
                    break;
                }
                let item = ready.pop_front().unwrap();
                let var = &self.variables[item.var_idx];
                let (layer, _) = var.statistical_layer.expect("statistical layer");
                let name = var.data.name.clone();
                let shape = var.chunk_shape;
                let points = Arc::clone(&var.spatial_points);
                let exec = execution.clone();
                let cancel = cancel_token.cloned();
                active_decode_scratch_bytes =
                    active_decode_scratch_bytes.saturating_add(item.scratch_bytes);
                peak_bytes = peak_bytes.max(
                    window_result_bytes
                        .saturating_add(in_flight_compressed_bytes)
                        .saturating_add(active_decode_scratch_bytes),
                );
                decodes.spawn(async move {
                    let permit = exec.acquire_decode_permit().await?;
                    let exec_blocking = exec.clone();
                    let samples_result = tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let started = Instant::now();
                        let samples = layer.decode_samples(
                            &name,
                            &item.encoded,
                            shape,
                            &points,
                            &exec_blocking,
                            || cancel.as_ref().is_some_and(CancellationToken::is_cancelled),
                        )?;
                        let decode_us = started.elapsed().as_micros() as u64;
                        Ok::<_, ReaderError>((samples, decode_us))
                    })
                    .await
                    .map_err(|e| {
                        ReaderError::Session(SessionError::Transport(redact(&format!(
                            "statistical decode task failed: {e}"
                        ))))
                    })??;
                    Ok(DecodedLayer {
                        var_idx: item.var_idx,
                        local_lead_pos: item.local_lead_pos,
                        actual_size: item.actual_size,
                        scratch_bytes: item.scratch_bytes,
                        decode_us: samples_result.1,
                        samples: samples_result.0,
                    })
                });
            }

            while next_task < task_count
                && fetches.len() < MAX_STAT_FETCH_CONCURRENCY
                && ready.len() < MAX_STAT_FETCH_CONCURRENCY
            {
                let var_idx = next_task % variable_count;
                let local_lead_pos = next_task / variable_count;
                let lead_pos = lead_range.start + local_lead_pos;
                let var = &self.variables[var_idx];
                let layer_size = var.layer_sizes[lead_pos];
                let idle = fetches.is_empty() && ready.is_empty() && decodes.is_empty();
                // An idle pipeline needs scratch only for the layer it starts.
                // With more work in flight, keep room to decode any ready layer.
                let scratch_reserve = if idle {
                    var.decode_scratch_bytes
                } else {
                    active_decode_scratch_bytes.max(max_scratch)
                };
                let projected = window_result_bytes
                    .saturating_add(in_flight_compressed_bytes)
                    .saturating_add(layer_size)
                    .saturating_add(scratch_reserve);
                if projected > MAX_DECODE_BUFFER_BYTES {
                    break;
                }
                next_task += 1;
                let (_, statistic_index) = var.statistical_layer.expect("statistical layer");
                let data = Arc::clone(&var.data);
                let init_index = self.init_index;
                let source_lead = self.leads[lead_pos].index as u64;
                let shape = var.chunk_shape;
                in_flight_compressed_bytes = in_flight_compressed_bytes.saturating_add(layer_size);
                peak_bytes = peak_bytes.max(
                    window_result_bytes
                        .saturating_add(in_flight_compressed_bytes)
                        .saturating_add(active_decode_scratch_bytes),
                );
                fetches.spawn(async move {
                    let started = Instant::now();
                    let encoded = crate::statistic::fetch(
                        &data,
                        init_index,
                        statistic_index,
                        source_lead,
                        shape,
                    )
                    .await?;
                    let fetch_us = started.elapsed().as_micros() as u64;
                    Ok((var_idx, local_lead_pos, layer_size, fetch_us, encoded))
                });
            }

            if fetches.is_empty() && decodes.is_empty() {
                return Err(ReaderError::Budget(
                    "statistical layer pipeline exceeded decode budget".into(),
                ));
            }

            tokio::select! {
                Some(joined) = fetches.join_next(), if !fetches.is_empty() => {
                    let (var_idx, local_lead_pos, reserved_size, fetch_us, encoded) = joined
                        .map_err(|e| {
                            ReaderError::Session(SessionError::Transport(redact(&format!(
                                "statistical fetch task failed: {e}"
                            ))))
                        })??;
                    stats.fetch_us = stats.fetch_us.saturating_add(fetch_us);
                    let var = &self.variables[var_idx];
                    match encoded {
                        None => {
                            if reserved_size != 0 {
                                return Err(SessionError::Transport(
                                    "statistical layer is missing from the snapshot".into(),
                                ).into());
                            }
                            in_flight_compressed_bytes =
                                in_flight_compressed_bytes.saturating_sub(reserved_size);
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
                        }
                        Some(encoded) => {
                            let actual_size = encoded.len() as u64;
                            if actual_size != reserved_size {
                                return Err(SessionError::Transport(
                                    "statistical layer length differs from the snapshot manifest".into(),
                                ).into());
                            }
                            stats.fetched_bytes = stats.fetched_bytes.saturating_add(actual_size);
                            ready.push_back(FetchedLayer {
                                var_idx,
                                local_lead_pos,
                                actual_size,
                                scratch_bytes: var.decode_scratch_bytes,
                                encoded,
                            });
                        }
                    }
                }
                Some(joined) = decodes.join_next(), if !decodes.is_empty() => {
                    let decoded = joined.map_err(|e| {
                        ReaderError::Session(SessionError::Transport(redact(&format!(
                            "statistical decode task failed: {e}"
                        ))))
                    })??;
                    in_flight_compressed_bytes =
                        in_flight_compressed_bytes.saturating_sub(decoded.actual_size);
                    active_decode_scratch_bytes =
                        active_decode_scratch_bytes.saturating_sub(decoded.scratch_bytes);
                    stats.decode_us = stats.decode_us.saturating_add(decoded.decode_us);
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
            }
        }
        stats.peak_buffer_bytes = stats.peak_buffer_bytes.max(peak_bytes);

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_budget_counts_every_statistical_layer_size_before_allocation() {
        // 64 variable tables alone fill 64 MiB. Even one extra live lead
        // index makes the total too large before the manifest is read.
        let budget = crate::membership::MAX_MEMBERSHIP_BYTES;
        assert_eq!(reserve_layer_size_tables(budget, 131_072, 64), Ok(0));
        assert_eq!(
            reserve_layer_size_tables(budget - 8, 131_072, 64),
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
