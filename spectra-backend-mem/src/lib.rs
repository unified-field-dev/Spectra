//! In-memory [`MetricsStorageBackend`] and [`EventStorageBackend`] for tests and quick start.
//!
//! Inject through `SpectraBuilder::metrics_backend` / `events_backend`, or use the
//! re-exports from the `spectra` crate (`MemMetricsBackend`, `MemEventsBackend`).
//!
//! - Data is process-local and lost on exit; not suitable for production durability.
//! - `query_aggregate` loads matching rows and runs [`spectra_core::aggregate_event_rows`]
//!   (Count and Sum; Pie/Bar need `group_by_field`).
//! - Uses `parking_lot::RwLock`; contended writes may block the async runtime thread briefly.

use std::collections::HashMap;

use parking_lot::RwLock;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use spectra_core::{
    aggregate_event_rows, row_matches_filter, EventAggregateResult, EventRow, EventStorageBackend,
    EventsAggregateFilter, EventsQueryFilter, GridFilterModel, LabelMatcher, MetricPoint,
    MetricsQueryRange, MetricsStorageBackend, PruneOutcome, Result, StorageEngineType,
    StorageStats,
};

/// Non-durable in-memory metrics storage.
///
/// Counter and gauge writes are appended as points and can be queried immediately. This backend
/// is the default `spectra` backend and is useful for local development and tests.
///
/// # Examples
///
/// Public crate wiring through `Spectra::builder()` (requires the `spectra` crate):
///
/// ```ignore
/// use std::sync::Arc;
/// use spectra::{MemEventsBackend, MemMetricsBackend, Spectra};
///
/// let spectra = Spectra::builder()
///     .metrics_backend(Arc::new(MemMetricsBackend::new()))
///     .events_backend(Arc::new(MemEventsBackend::new()))
///     .embedded()
///     .build()?;
/// ```
///
/// Direct backend usage:
///
/// ```no_run
/// use chrono::{Duration, Utc};
/// use serde_json::json;
/// use spectra_backend_mem::MemMetricsBackend;
/// use spectra_core::{MetricsQueryRange, MetricsStorageBackend};
///
/// # async fn example() -> spectra_core::Result<()> {
/// let backend = MemMetricsBackend::new();
/// let now = Utc::now();
/// backend.record_counter("cache_hits", &json!({"region": "us"}), 1, now).await?;
///
/// let points = backend.query_range(MetricsQueryRange {
///     metric_name: "cache_hits".into(),
///     start: now - Duration::seconds(1),
///     end: now + Duration::seconds(1),
///     label_matchers: vec![],
/// }).await?;
/// assert_eq!(points.len(), 1);
/// # Ok(())
/// # }
/// ```
#[derive(Default)]
pub struct MemMetricsBackend {
    points: RwLock<Vec<StoredMetric>>,
}

#[derive(Clone)]
struct StoredMetric {
    name: String,
    value: f64,
    labels: Value,
    ts: DateTime<Utc>,
}

impl MemMetricsBackend {
    /// Create an empty in-memory metrics backend.
    ///
    /// Writes are process-local and discarded when the process exits. Inject the result into
    /// `Spectra::builder().metrics_backend(...)` for a full runtime, or call storage trait
    /// methods directly in tests.
    ///
    /// # Examples
    ///
    /// ```
    /// use spectra_backend_mem::MemMetricsBackend;
    /// use spectra_core::{MetricsStorageBackend, StorageEngineType};
    ///
    /// let backend = MemMetricsBackend::new();
    /// assert_eq!(backend.engine_type(), StorageEngineType::Mem);
    /// ```
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl MetricsStorageBackend for MemMetricsBackend {
    fn engine_type(&self) -> StorageEngineType {
        StorageEngineType::Mem
    }

    async fn record_counter(
        &self,
        name: &str,
        labels: &Value,
        delta: i64,
        ts: DateTime<Utc>,
    ) -> Result<()> {
        let mut guard = self.points.write();
        guard.push(StoredMetric {
            name: name.to_string(),
            value: delta as f64,
            labels: labels.clone(),
            ts,
        });
        Ok(())
    }

    async fn record_gauge(
        &self,
        name: &str,
        labels: &Value,
        value: f64,
        ts: DateTime<Utc>,
    ) -> Result<()> {
        let mut guard = self.points.write();
        guard.push(StoredMetric {
            name: name.to_string(),
            value,
            labels: labels.clone(),
            ts,
        });
        Ok(())
    }

    async fn query_range(&self, query: MetricsQueryRange) -> Result<Vec<MetricPoint>> {
        let guard = self.points.read();
        Ok(guard
            .iter()
            .filter(|p| p.name == query.metric_name)
            .filter(|p| p.ts >= query.start && p.ts <= query.end)
            .filter(|p| labels_match(&p.labels, &query.label_matchers))
            .map(|p| MetricPoint {
                ts: p.ts,
                value: p.value,
                labels: p.labels.clone(),
            })
            .collect())
    }

    async fn metric_stats(&self, name: &str) -> Result<StorageStats> {
        let guard = self.points.read();
        let mut stats = StorageStats::default();
        for p in guard.iter().filter(|p| p.name == name) {
            stats.rows += 1;
            stats.first_ts = Some(stats.first_ts.map_or(p.ts, |t| t.min(p.ts)));
            stats.last_ts = Some(stats.last_ts.map_or(p.ts, |t| t.max(p.ts)));
        }
        Ok(stats)
    }

    async fn prune_before(&self, before: DateTime<Utc>, max_rows: u32) -> Result<PruneOutcome> {
        let mut guard = self.points.write();
        let deleted = drain_oldest(&mut guard, max_rows, |p| p.ts, before);
        Ok(PruneOutcome::capped(deleted, max_rows))
    }
}

/// Removes up to `max_rows` entries with `ts < before`, oldest first; returns the count.
fn drain_oldest<T>(
    rows: &mut Vec<T>,
    max_rows: u32,
    ts_of: impl Fn(&T) -> DateTime<Utc>,
    before: DateTime<Utc>,
) -> u64 {
    drain_oldest_matching(rows, max_rows, &ts_of, |r| ts_of(r) < before)
}

/// Removes up to `max_rows` entries for which `matches` holds, oldest first; returns the count.
fn drain_oldest_matching<T>(
    rows: &mut Vec<T>,
    max_rows: u32,
    ts_of: impl Fn(&T) -> DateTime<Utc>,
    matches: impl Fn(&T) -> bool,
) -> u64 {
    let mut stale: Vec<(DateTime<Utc>, usize)> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| matches(r))
        .map(|(i, r)| (ts_of(r), i))
        .collect();
    stale.sort();
    stale.truncate(max_rows as usize);
    let mut idx: Vec<usize> = stale.into_iter().map(|(_, i)| i).collect();
    idx.sort_unstable_by(|a, b| b.cmp(a));
    for i in &idx {
        rows.remove(*i);
    }
    idx.len() as u64
}

/// Non-durable in-memory structured-event storage keyed by logical table name.
///
/// Rows are available immediately after append, which makes this backend useful for tests and
/// local development.
///
/// # Examples
///
/// Public crate wiring through `Spectra::builder()` (requires the `spectra` crate):
///
/// ```ignore
/// use std::sync::Arc;
/// use spectra::{MemEventsBackend, MemMetricsBackend, Spectra};
///
/// let spectra = Spectra::builder()
///     .metrics_backend(Arc::new(MemMetricsBackend::new()))
///     .events_backend(Arc::new(MemEventsBackend::new()))
///     .embedded()
///     .build()?;
/// ```
///
/// Direct backend usage:
///
/// ```no_run
/// use chrono::Utc;
/// use serde_json::json;
/// use spectra_backend_mem::MemEventsBackend;
/// use spectra_core::{EventStorageBackend, EventsQueryFilter};
///
/// # async fn example() -> spectra_core::Result<()> {
/// let backend = MemEventsBackend::new();
/// backend.append_row(
///     "request_log",
///     &json!({"message": "handled"}),
///     Utc::now(),
///     None,
/// ).await?;
///
/// let rows = backend.query_rows(EventsQueryFilter {
///     table: "request_log".into(),
///     ..Default::default()
/// }).await?;
/// assert_eq!(rows.len(), 1);
/// # Ok(())
/// # }
/// ```
#[derive(Default)]
pub struct MemEventsBackend {
    rows: RwLock<HashMap<String, Vec<StoredEvent>>>,
}

#[derive(Clone)]
struct StoredEvent {
    fields: Value,
    ts: DateTime<Utc>,
}

impl MemEventsBackend {
    /// Create an empty in-memory events backend.
    ///
    /// Rows are keyed by logical table name and discarded when the process exits. Inject the
    /// result into `Spectra::builder().events_backend(...)` for a full runtime.
    ///
    /// # Examples
    ///
    /// ```
    /// use spectra_backend_mem::MemEventsBackend;
    /// use spectra_core::{EventStorageBackend, StorageEngineType};
    ///
    /// let backend = MemEventsBackend::new();
    /// assert_eq!(backend.engine_type(), StorageEngineType::Mem);
    /// ```
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl EventStorageBackend for MemEventsBackend {
    fn engine_type(&self) -> StorageEngineType {
        StorageEngineType::Mem
    }

    async fn append_row(
        &self,
        table: &str,
        fields: &Value,
        ts: DateTime<Utc>,
        _correlation_id: Option<&str>,
    ) -> Result<()> {
        let mut guard = self.rows.write();
        guard
            .entry(table.to_string())
            .or_default()
            .push(StoredEvent {
                fields: fields.clone(),
                ts,
            });
        Ok(())
    }

    async fn query_rows(&self, filter: EventsQueryFilter) -> Result<Vec<EventRow>> {
        let guard = self.rows.read();
        let Some(rows) = guard.get(&filter.table) else {
            return Ok(Vec::new());
        };
        let out: Vec<EventRow> = rows
            .iter()
            .filter(|r| filter.start.map(|s| r.ts >= s).unwrap_or(true))
            .filter(|r| filter.end.map(|e| r.ts <= e).unwrap_or(true))
            .map(|r| EventRow {
                ts: r.ts,
                fields: r.fields.clone(),
            })
            .collect();
        Ok(spectra_core::finalize_event_rows(out, &filter))
    }

    async fn event_stats(&self, table: &str) -> Result<StorageStats> {
        let guard = self.rows.read();
        let Some(rows) = guard.get(table) else {
            return Ok(StorageStats::default());
        };
        Ok(StorageStats {
            rows: rows.len() as u64,
            first_ts: rows.iter().map(|r| r.ts).min(),
            last_ts: rows.iter().map(|r| r.ts).max(),
        })
    }

    async fn query_aggregate(&self, filter: EventsAggregateFilter) -> Result<EventAggregateResult> {
        let rows = {
            let guard = self.rows.read();
            let scoped: Vec<EventRow> = guard
                .get(&filter.table)
                .map(|rows| {
                    rows.iter()
                        .filter(|r| r.ts >= filter.start && r.ts <= filter.end)
                        .map(|r| EventRow {
                            ts: r.ts,
                            fields: r.fields.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            spectra_core::select_event_rows(
                scoped,
                &EventsQueryFilter {
                    partition: filter.partition.clone(),
                    filter: filter.filter.clone(),
                    ..Default::default()
                },
            )
        };
        Ok(aggregate_event_rows(filter.view, &filter, &rows))
    }

    async fn prune_before(
        &self,
        table: &str,
        before: DateTime<Utc>,
        max_rows: u32,
    ) -> Result<PruneOutcome> {
        let mut guard = self.rows.write();
        let Some(rows) = guard.get_mut(table) else {
            return Ok(PruneOutcome::default());
        };
        let deleted = drain_oldest(rows, max_rows, |r| r.ts, before);
        Ok(PruneOutcome::capped(deleted, max_rows))
    }

    async fn delete_where(
        &self,
        table: &str,
        filter: &GridFilterModel,
        max_rows: u32,
    ) -> Result<PruneOutcome> {
        let mut guard = self.rows.write();
        let Some(rows) = guard.get_mut(table) else {
            return Ok(PruneOutcome::default());
        };
        let deleted = drain_oldest_matching(
            rows,
            max_rows,
            |r| r.ts,
            |r| {
                row_matches_filter(
                    &EventRow {
                        ts: r.ts,
                        fields: r.fields.clone(),
                    },
                    filter,
                )
            },
        );
        Ok(PruneOutcome::capped(deleted, max_rows))
    }
}

fn labels_match(labels: &Value, matchers: &[LabelMatcher]) -> bool {
    matchers.iter().all(|m| {
        labels
            .get(&m.key)
            .and_then(|v| v.as_str())
            .map(|v| v == m.value)
            .unwrap_or(false)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use serde_json::json;

    #[tokio::test]
    async fn metrics_roundtrip() {
        let backend = MemMetricsBackend::new();
        let ts = Utc::now();
        backend
            .record_counter("hits", &json!({"k": "v"}), 3, ts)
            .await
            .expect("write");
        let points = backend
            .query_range(MetricsQueryRange {
                metric_name: "hits".into(),
                start: ts - Duration::seconds(1),
                end: ts + Duration::seconds(1),
                label_matchers: vec![],
            })
            .await
            .expect("query");
        assert_eq!(points.len(), 1);
        assert!((points[0].value - 3.0).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn aggregate_counts_rows_past_query_cap() {
        let backend = MemEventsBackend::new();
        let ts = Utc::now();
        for _ in 0..1500 {
            backend
                .append_row("req_log", &json!({"msg": "ok"}), ts, None)
                .await
                .expect("write");
        }
        let rows = backend
            .query_rows(EventsQueryFilter {
                table: "req_log".into(),
                ..Default::default()
            })
            .await
            .expect("rows");
        assert_eq!(rows.len(), 1000);
        let filter = EventsAggregateFilter {
            table: "req_log".into(),
            start: ts - Duration::seconds(1),
            end: ts + Duration::seconds(1),
            partition: None,
            filter: Default::default(),
            measure: Default::default(),
            measure_field: None,
            time_bucket_secs: Some(3600),
            group_by_field: None,
            row_fields: Vec::new(),
            pivot_field: None,
            view: spectra_core::EventExploreView::TimeSeries,
        };
        match backend.query_aggregate(filter).await.expect("aggregate") {
            EventAggregateResult::TimeSeries { series, .. } => {
                let total: f64 = series
                    .iter()
                    .flat_map(|s| s.points.iter())
                    .map(|p| p.value)
                    .sum();
                assert!((total - 1500.0).abs() < f64::EPSILON, "total={total}");
            }
            other => panic!("unexpected result {other:?}"),
        }
    }

    #[tokio::test]
    async fn events_roundtrip() {
        let backend = MemEventsBackend::new();
        let ts = Utc::now();
        backend
            .append_row("req_log", &json!({"msg": "ok"}), ts, None)
            .await
            .expect("write");
        let rows = backend
            .query_rows(EventsQueryFilter {
                table: "req_log".into(),
                start: Some(ts - Duration::seconds(1)),
                end: Some(ts + Duration::seconds(1)),
                ..Default::default()
            })
            .await
            .expect("query");
        assert_eq!(rows.len(), 1);
    }
}
