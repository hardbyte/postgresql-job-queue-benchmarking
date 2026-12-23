//! Long-horizon scenario: fixed-rate producer + steady consumer, with rolling
//! JSONL telemetry samples emitted every `SAMPLE_EVERY_S`.
//!
//! Contract: CONTRIBUTING_ADAPTERS.md
//!
//! Startup: emits one descriptor record, then runs indefinitely. SIGTERM
//! flushes pending samples and exits 0 within 5s.

use async_trait::async_trait;
use awa_macros::JobArgs;
use awa_model::{
    insert, insert_many_copy_from_pool, migrations, InsertParams, QueueStorage, QueueStorageConfig,
};
use awa_worker::{
    Client, JobContext, JobError, JobResult, QueueConfig, TransitionWorkerRole, Worker,
};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tokio::time::{interval_at, MissedTickBehavior};

use crate::callbacks::{CallbackWaits, CALLBACK_QUEUE};
use crate::diagnostics::{
    haystack_completions, maintenance_totals, soak_diagnostics_enabled, DuplicateTracker,
    PointReads, PoolSampler, HANDLER_RETURNS, HAYSTACK_COMPLETED,
};
use crate::operator::{JobStarts, Operator};
use crate::scenario_controls::{failure_outcome, herd_batches, ScenarioControls};

const PRODUCER_SEQUENCE_STRIDE: i64 = 1_000_000_000_000;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
pub struct LongHorizonJob {
    pub seq: i64,
    /// Wall-clock producer timestamp in unix milliseconds. Used for
    /// subscriber and end-to-end latency.
    pub produced_at_ms: i64,
    /// Synthetic semantics knob for the Awa-only retry benchmark: fail once
    /// on the first attempt, then succeed on retry.
    pub fail_first_attempt: bool,
    /// Arbitrary filler so jobs approximate the declared payload size.
    pub padding: String,
    /// Injected failure tag (`transient` / `poison`); see scenario_controls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fail_attempts: Option<i16>,
    /// Intended run_at for scheduled-herd jobs, unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at_ms: Option<i64>,
    /// Mass-abandonment tag; see scenario_controls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abandon: Option<u8>,
}

/// Shared, bounded-memory rolling window of sample events for percentiles.
struct LatencyWindow {
    /// (captured_at, latency_ms) ring buffer — enforces the 30s window when
    /// samples are consumed.
    events: VecDeque<(Instant, f64)>,
    /// Pre-allocated histogram we fold the ring into at sample time.
    hist: Histogram<u64>,
}

impl LatencyWindow {
    fn new() -> Self {
        // 3 sig figs, up to ~60s, per HDR best practice.
        Self {
            events: VecDeque::with_capacity(4096),
            hist: Histogram::<u64>::new_with_bounds(1, 60_000 * 1_000, 3).unwrap(),
        }
    }

    fn record(&mut self, latency_ms: f64) {
        self.events.push_back((Instant::now(), latency_ms));
    }

    /// Snapshot p50/p95/p99 across the trailing `window`.
    fn snapshot(&mut self, window: Duration) -> Option<(f64, f64, f64, usize)> {
        let cutoff = Instant::now() - window;
        while let Some(&(t, _)) = self.events.front() {
            if t < cutoff {
                self.events.pop_front();
            } else {
                break;
            }
        }
        if self.events.is_empty() {
            return None;
        }
        self.hist.reset();
        for &(_, v) in &self.events {
            // Microseconds of precision.
            let _ = self.hist.record((v * 1_000.0).round().max(1.0) as u64);
        }
        let p50 = self.hist.value_at_quantile(0.50) as f64 / 1_000.0;
        let p95 = self.hist.value_at_quantile(0.95) as f64 / 1_000.0;
        let p99 = self.hist.value_at_quantile(0.99) as f64 / 1_000.0;
        Some((p50, p95, p99, self.events.len()))
    }
}

/// What the synthetic worker does on each invocation. Selected by the
/// `WORKER_FAIL_MODE` env var; default = `Success`.
#[derive(Copy, Clone, Debug, Default)]
enum WorkerFailMode {
    /// Always succeed (the historical default).
    #[default]
    Success,
    /// Mirror the legacy `JOB_FAIL_FIRST_MOD` shape: fail attempt 1
    /// with a retryable error, succeed on attempt 2+.
    RetryableFirst,
    /// Every attempt returns `JobError::Terminal`. With `max_attempts=1`
    /// on the producer side, every job lands in `awa.dlq_entries`.
    TerminalAlways,
}

impl WorkerFailMode {
    fn from_env() -> Self {
        match std::env::var("WORKER_FAIL_MODE")
            .unwrap_or_else(|_| "success".into())
            .to_ascii_lowercase()
            .as_str()
        {
            "retryable-first" | "retryable_first" => Self::RetryableFirst,
            "terminal-always" | "terminal_always" => Self::TerminalAlways,
            _ => Self::Success,
        }
    }
}

struct LongHorizonWorker {
    work_ms: u64,
    fail_mode: WorkerFailMode,
    subscriber_latencies: Arc<Mutex<LatencyWindow>>,
    end_to_end_latencies: Arc<Mutex<LatencyWindow>>,
    completed_counter: Arc<AtomicU64>,
    retryable_failures_counter: Arc<AtomicU64>,
    completed_priority_1_counter: Arc<AtomicU64>,
    completed_priority_4_counter: Arc<AtomicU64>,
    completed_original_priority_1_counter: Arc<AtomicU64>,
    completed_original_priority_4_counter: Arc<AtomicU64>,
    aged_completion_counter: Arc<AtomicU64>,
    controls: Arc<ScenarioControls>,
    point_reads: Option<Arc<PointReads>>,
    operator_starts: Option<Arc<JobStarts>>,
    /// `AWA_FAIL_ALIGN_MS`: an injected failure runs the job's work first,
    /// then returns at the next multiple of this many wall-clock ms, so the
    /// failing handlers in flight return together.
    fail_align_ms: Option<i64>,
    duplicates: Option<Arc<DuplicateTracker>>,
}

#[async_trait]
impl Worker for LongHorizonWorker {
    fn kind(&self) -> &'static str {
        "long_horizon_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let tracked_id = self.duplicates.as_ref().and_then(|_| {
            let args = ctx.job.args.as_object()?;
            let untracked = !args.contains_key("produced_at_ms")
                || args.get("run_at_ms").is_some_and(|v| !v.is_null())
                || args.get("abandon").is_some_and(|v| !v.is_null());
            (!untracked).then_some(ctx.job.id)
        });
        if let (Some(tracker), Some(job_id)) = (&self.duplicates, tracked_id) {
            tracker.start(job_id);
        }
        let result = self.run(ctx).await;
        if let (Some(tracker), Some(job_id)) = (&self.duplicates, tracked_id) {
            tracker.finish(job_id, matches!(result, Ok(JobResult::Completed)));
        }
        HANDLER_RETURNS.fetch_add(1, Ordering::Relaxed);
        result
    }
}

impl LongHorizonWorker {
    async fn run(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if let Some(starts) = &self.operator_starts {
            starts.record();
        }
        if let Some(point_reads) = &self.point_reads {
            point_reads.observe(ctx.job.id);
        }
        if !ctx
            .job
            .args
            .as_object()
            .is_some_and(|args| args.contains_key("produced_at_ms"))
        {
            // A haystack job an operator lane op moved onto a bench queue.
            if let Some(seq) = ctx.job.args.get("seq").and_then(|v| v.as_i64()) {
                haystack_completions().finish(seq, true);
                HAYSTACK_COMPLETED.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(JobResult::Completed);
        }
        let args: LongHorizonJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|err| JobError::Terminal(format!("failed to deserialize args: {err}")))?;
        if args.abandon.is_some() {
            self.controls.hold_if_abandoning().await;
            if self.work_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.work_ms)).await;
            }
            self.controls.on_rescued_complete();
            return Ok(JobResult::Completed);
        }
        if args.fail.is_some() || args.run_at_ms.is_some() {
            self.controls.on_start(args.run_at_ms);
            if let Some(kind) = args.fail.as_deref() {
                if let Some(outcome) = failure_outcome(
                    kind,
                    args.fail_attempts,
                    ctx.job.attempt,
                    ctx.job.max_attempts,
                ) {
                    if let Some(align_ms) = self.fail_align_ms {
                        if self.work_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(self.work_ms)).await;
                        }
                        let now_ms = now_epoch_ms();
                        let wait_ms = align_ms - now_ms.rem_euclid(align_ms);
                        tokio::time::sleep(Duration::from_millis(wait_ms as u64)).await;
                    }
                    self.controls.record_failure(kind, outcome);
                    return Err(JobError::retryable_msg(format!(
                        "injected {kind} failure (attempt {})",
                        ctx.job.attempt
                    )));
                }
            }
            if self.work_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.work_ms)).await;
            }
            self.controls
                .on_complete(args.fail.as_deref(), args.run_at_ms);
            if args.run_at_ms.is_none() {
                self.completed_counter.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(JobResult::Completed);
        }
        match self.fail_mode {
            WorkerFailMode::Success => {}
            WorkerFailMode::RetryableFirst => {
                if args.fail_first_attempt && ctx.job.attempt == 1 {
                    self.retryable_failures_counter
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(JobError::retryable_msg(
                        "synthetic first-attempt retryable failure",
                    ));
                }
            }
            WorkerFailMode::TerminalAlways => {
                self.retryable_failures_counter
                    .fetch_add(1, Ordering::Relaxed);
                return Err(JobError::Terminal(
                    "synthetic terminal failure (WORKER_FAIL_MODE=terminal-always)".into(),
                ));
            }
        }
        // Legacy fail-first-attempt path stays active when caller set
        // JOB_FAIL_FIRST_MOD without picking a fail mode (back-compat).
        if matches!(self.fail_mode, WorkerFailMode::Success)
            && args.fail_first_attempt
            && ctx.job.attempt == 1
        {
            self.retryable_failures_counter
                .fetch_add(1, Ordering::Relaxed);
            return Err(JobError::retryable_msg(
                "synthetic first-attempt retryable failure",
            ));
        }
        let subscriber_latency_ms = (now_epoch_ms() - args.produced_at_ms).max(0) as f64;
        self.subscriber_latencies
            .lock()
            .await
            .record(subscriber_latency_ms);
        if self.work_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.work_ms)).await;
        }
        let end_to_end_latency_ms = (now_epoch_ms() - args.produced_at_ms).max(0) as f64;
        self.end_to_end_latencies
            .lock()
            .await
            .record(end_to_end_latency_ms);
        self.completed_counter.fetch_add(1, Ordering::Relaxed);
        match ctx.job.priority {
            1 => {
                self.completed_priority_1_counter
                    .fetch_add(1, Ordering::Relaxed);
            }
            4 => {
                self.completed_priority_4_counter
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        let original_priority = ctx
            .job
            .metadata
            .get("_awa_original_priority")
            .and_then(|value| value.as_i64())
            .and_then(|value| i16::try_from(value).ok())
            .unwrap_or(ctx.job.priority);
        match original_priority {
            1 => {
                self.completed_original_priority_1_counter
                    .fetch_add(1, Ordering::Relaxed);
            }
            4 => {
                self.completed_original_priority_4_counter
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        if original_priority != ctx.job.priority {
            self.aged_completion_counter.fetch_add(1, Ordering::Relaxed);
        }
        Ok(JobResult::Completed)
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn env_u32(name: &str, default: u32) -> u32 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn env_string(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_u16(name: &str, default: u16) -> u16 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn priority_aging_interval() -> Duration {
    Duration::from_millis(
        std::env::var("PRIORITY_AGING_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60_000),
    )
}

fn parse_priority_pattern() -> Vec<i16> {
    let raw = env_string("JOB_PRIORITY_PATTERN", "2");
    let parsed: Vec<i16> = raw
        .split(',')
        .filter_map(|part| {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                return None;
            }
            trimmed.parse::<i16>().ok().filter(|p| (1..=4).contains(p))
        })
        .collect();
    if parsed.is_empty() {
        vec![2]
    } else {
        parsed
    }
}

fn read_producer_rate(default: u64) -> u64 {
    let Some(path) = std::env::var("PRODUCER_RATE_CONTROL_FILE").ok() else {
        return default;
    };
    std::fs::read_to_string(path)
        .ok()
        .and_then(|raw| raw.trim().parse::<f64>().ok())
        .map(|value| value.max(0.0) as u64)
        .unwrap_or(default)
}

/// `JOB_PAYLOAD_KIND=random` swaps the compressible `x` filler for
/// base64-alphabet noise so TOAST compression can't shrink large payloads.
fn payload_padding(len: usize) -> String {
    if std::env::var("JOB_PAYLOAD_KIND").as_deref() != Ok("random") {
        return "x".repeat(len);
    }
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15 ^ now_epoch_ms() as u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ALPHABET[(state >> 58) as usize] as char
        })
        .collect()
}

/// Blocks until `CONSUMER_GATE_FILE` reads `open` (returns immediately when
/// the variable is unset). Consumers start only after this resolves.
async fn wait_for_consumer_gate(shutdown: &AtomicBool) {
    let Ok(path) = std::env::var("CONSUMER_GATE_FILE") else {
        return;
    };
    while !shutdown.load(Ordering::Relaxed) {
        if std::fs::read_to_string(&path)
            .map(|raw| raw.trim() == "open")
            .unwrap_or(false)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn now_iso_ms() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() as i64;
    let millis = now.subsec_millis();
    let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, millis * 1_000_000)
        .unwrap_or_else(chrono::Utc::now);
    dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn emit(record: serde_json::Value) {
    // Single println per sample: tailer is line-buffered.
    println!("{}", record);
}

fn instance_id() -> u32 {
    env_u32("BENCH_INSTANCE_ID", 0)
}

/// `AWA_PRODUCER_ISOLATION=repeatable_read|serializable`: enqueue each batch
/// in the application's own transaction at that isolation level, through
/// `insert_many`, as a service enqueueing alongside its own writes would.
/// Unset, the producer uses awa's own enqueue paths, which run at READ
/// COMMITTED. Applies to queue storage only.
fn producer_isolation() -> Option<&'static str> {
    match std::env::var("AWA_PRODUCER_ISOLATION").ok()?.as_str() {
        "" | "read_committed" => None,
        "repeatable_read" => Some("REPEATABLE READ"),
        "serializable" => Some("SERIALIZABLE"),
        other => panic!(
            "AWA_PRODUCER_ISOLATION must be read_committed, repeatable_read or serializable; got {other}"
        ),
    }
}

/// Insert `params` in one transaction at `level`. A serialization failure
/// (SQLSTATE 40001) rolls the whole batch back, so it is retried from the
/// start, a few times, as an application would.
async fn insert_in_application_transaction(
    pool: &sqlx::PgPool,
    level: &str,
    params: &[InsertParams],
) -> Result<usize, awa_model::AwaError> {
    const ATTEMPTS: u32 = 5;
    let mut attempt = 1;
    loop {
        let result: Result<usize, awa_model::AwaError> = async {
            let mut tx = pool.begin().await.map_err(awa_model::AwaError::from)?;
            sqlx::query(super::runtime_sql(&format!(
                "SET TRANSACTION ISOLATION LEVEL {level}"
            )))
            .execute(&mut *tx)
            .await
            .map_err(awa_model::AwaError::from)?;
            let inserted = awa_model::insert_many(&mut *tx, params).await?.len();
            tx.commit().await.map_err(awa_model::AwaError::from)?;
            Ok(inserted)
        }
        .await;
        match result {
            Err(awa_model::AwaError::Database(ref err))
                if attempt < ATTEMPTS
                    && err.as_database_error().and_then(|db| db.code()).as_deref()
                        == Some("40001") =>
            {
                attempt += 1;
            }
            other => return other,
        }
    }
}

fn producer_enabled() -> bool {
    // Only instance 0 observes queue depth, so in depth-target mode it is
    // the only replica that can produce against the target.
    if env_string("PRODUCER_MODE", "fixed") == "depth-target" {
        instance_id() == 0
    } else if env_u32("PRODUCER_ONLY_INSTANCE_ZERO", 0) == 0 {
        true
    } else {
        instance_id() == 0
    }
}

fn observer_enabled() -> bool {
    instance_id() == 0
}

/// Replica 0 normally migrates. In a rolling upgrade the first replica on the
/// newer build may be another one, and awa refuses to start against an older
/// schema, so it applies the migrations first, as a deploy would.
async fn migrate_if_behind(pool: &sqlx::PgPool) {
    let version = migrations::current_version(pool)
        .await
        .expect("Failed to read the awa schema version");
    if version < migrations::CURRENT_VERSION {
        let started = Instant::now();
        migrations::run(pool).await.expect("Failed to migrate");
        eprintln!(
            "[awa] migrated schema v{version} to v{} in {:.2}s",
            migrations::CURRENT_VERSION,
            started.elapsed().as_secs_f64()
        );
    }
}

async fn wait_for_queue_storage_substrate(pool: &sqlx::PgPool, config: &QueueStorageConfig) {
    let mut required = vec![
        "queue_ring_state".to_string(),
        "queue_ring_slots".to_string(),
        "lease_ring_state".to_string(),
        "lease_ring_slots".to_string(),
        "claim_ring_state".to_string(),
        "claim_ring_slots".to_string(),
        "queue_lanes".to_string(),
        "queue_enqueue_heads".to_string(),
        "queue_claim_heads".to_string(),
        "queue_terminal_live_counts".to_string(),
        "queue_terminal_rollups".to_string(),
        "attempt_state".to_string(),
        "deferred_jobs".to_string(),
        "dlq_entries".to_string(),
        "ready_entries".to_string(),
        "ready_tombstones".to_string(),
        "done_entries".to_string(),
        "leases".to_string(),
    ];
    for slot in 0..config.queue_slot_count {
        required.push(format!("ready_entries_{slot}"));
        required.push(format!("ready_tombstones_{slot}"));
        required.push(format!("done_entries_{slot}"));
    }
    for slot in 0..config.lease_slot_count {
        required.push(format!("leases_{slot}"));
    }
    for slot in 0..config.claim_slot_count {
        required.push(format!("lease_claims_{slot}"));
        required.push(format!("lease_claim_closures_{slot}"));
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let ready = sqlx::query_scalar::<_, bool>(
            r#"
            SELECT count(*)::int = cardinality($2::text[])
            FROM unnest($2::text[]) AS required(relname)
            WHERE EXISTS (
                SELECT 1
                FROM pg_class AS c
                JOIN pg_namespace AS n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = required.relname
            )
            "#,
        )
        .bind(&config.schema)
        .bind(&required)
        .fetch_one(pool)
        .await
        .unwrap_or(false);

        if ready {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "timed out waiting for queue_storage substrate in schema {}",
                config.schema
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[allow(clippy::too_many_arguments)]
fn build_batch_params(
    queue_names: &[String],
    next_seq: &mut i64,
    batch_size: usize,
    priority_pattern: &[i16],
    fail_first_mod: i64,
    max_attempts: i16,
    padding: &str,
    controls: &ScenarioControls,
) -> (Vec<InsertParams>, usize) {
    let mut params = Vec::with_capacity(batch_size);
    let mut abandon_tagged = 0;
    for _ in 0..batch_size {
        let seq = *next_seq;
        let priority = priority_pattern[seq.rem_euclid(priority_pattern.len() as i64) as usize];
        // Round-robin across queues. With BENCH_QUEUE_COUNT=1 (the
        // default) this collapses to a single queue and the slice is
        // length-1.
        let queue_name = &queue_names[seq.rem_euclid(queue_names.len() as i64) as usize];
        let tag = controls.tag(seq);
        let args = LongHorizonJob {
            seq,
            produced_at_ms: now_epoch_ms(),
            fail_first_attempt: fail_first_mod > 0 && seq.rem_euclid(fail_first_mod) == 0,
            padding: padding.to_owned(),
            fail: tag.as_ref().map(|tag| tag.kind.to_owned()),
            fail_attempts: tag.and_then(|tag| tag.fail_attempts),
            run_at_ms: None,
            abandon: controls.abandon_tag(),
        };
        abandon_tagged += usize::from(args.abandon.is_some());
        params.push(
            insert::params_with(
                &args,
                awa_model::InsertOpts {
                    queue: queue_name.clone(),
                    priority,
                    max_attempts,
                    ..Default::default()
                },
            )
            .expect("failed to build queue storage params"),
        );
        *next_seq += 1;
    }
    (params, abandon_tagged)
}

fn queue_storage_event_tables(
    schema: &str,
    queue_slot_count: usize,
    lease_slot_count: usize,
    claim_slot_count: usize,
) -> Vec<String> {
    // Only register child partitions and unpartitioned tables.
    // pgstattuple cannot operate on partitioned parents
    // (`lease_claims`, `lease_claim_closures`, `ready_entries`,
    // `ready_tombstones`, `done_entries`, `leases`), so registering parents would just
    // spam the collector with errors and never produce a row.
    // `deferred_jobs`, `dlq_entries`, `attempt_state`, and the
    // queue/lease/claim ring state/slot tables are unpartitioned —
    // pgstattuple works on them directly.
    let mut tables = vec![
        format!("{schema}.queue_ring_state"),
        format!("{schema}.queue_ring_slots"),
        format!("{schema}.lease_ring_state"),
        format!("{schema}.lease_ring_slots"),
        format!("{schema}.claim_ring_state"),
        format!("{schema}.claim_ring_slots"),
        format!("{schema}.queue_lanes"),
        format!("{schema}.queue_enqueue_heads"),
        format!("{schema}.queue_claim_heads"),
        format!("{schema}.queue_terminal_live_counts"),
        format!("{schema}.queue_terminal_rollups"),
        format!("{schema}.attempt_state"),
        format!("{schema}.deferred_jobs"),
        format!("{schema}.dlq_entries"),
    ];
    for slot in 0..queue_slot_count {
        tables.push(format!("{schema}.ready_entries_{slot}"));
        tables.push(format!("{schema}.ready_tombstones_{slot}"));
        tables.push(format!("{schema}.done_entries_{slot}"));
    }
    for slot in 0..lease_slot_count {
        tables.push(format!("{schema}.leases_{slot}"));
    }
    for slot in 0..claim_slot_count {
        tables.push(format!("{schema}.lease_claims_{slot}"));
        tables.push(format!("{schema}.lease_claim_closures_{slot}"));
    }
    tables
}

fn canonical_event_tables() -> Vec<String> {
    vec![
        "awa.jobs_hot".to_string(),
        "awa.scheduled_jobs".to_string(),
        "awa.queue_state_counts".to_string(),
    ]
}

fn emit_descriptor(system: &str, db_name: &str, event_tables: Vec<String>) {
    emit(json!({
        "kind": "descriptor",
        "system": system,
        "instance_id": instance_id(),
        "event_tables": event_tables,
        "event_indexes": [],
        "extensions": [],
        "version": env!("CARGO_PKG_VERSION"),
        "schema_version": env_string("AWA_SCHEMA_VERSION", "current"),
        "db_name": db_name,
        "abandon_rescue": "stale-heartbeat and deadline rescue (heartbeat_staleness 90 s default, LEASE_DEADLINE_MS)",
        "started_at": now_iso_ms(),
    }));
}

async fn poll_canonical_depths(
    pool: &sqlx::PgPool,
    queue_name: &str,
) -> Result<(u64, u64, u64, u64), sqlx::Error> {
    let (available, running, retryable, scheduled): (i64, i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            COALESCE((SELECT count(*)::bigint FROM awa.jobs_hot WHERE queue = $1 AND state = 'available'), 0) AS available,
            COALESCE((SELECT count(*)::bigint FROM awa.jobs_hot WHERE queue = $1 AND state = 'running'), 0) AS running,
            COALESCE((SELECT count(*)::bigint FROM awa.scheduled_jobs WHERE queue = $1 AND state = 'retryable'), 0) AS retryable,
            COALESCE((SELECT count(*)::bigint FROM awa.scheduled_jobs WHERE queue = $1 AND state = 'scheduled'), 0) AS scheduled
        "#,
    )
    .bind(queue_name)
    .fetch_one(pool)
    .await?;
    Ok((
        available.max(0) as u64,
        running.max(0) as u64,
        retryable.max(0) as u64,
        scheduled.max(0) as u64,
    ))
}

pub async fn run() {
    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let producer_rate = env_u64("PRODUCER_RATE", 800);
    let producer_mode = env_string("PRODUCER_MODE", "fixed");
    let target_depth = env_u64("TARGET_DEPTH", 1000);
    let worker_count = env_u32("WORKER_COUNT", 32);
    let payload_bytes = env_u64("JOB_PAYLOAD_BYTES", 256);
    let work_ms = env_u64("JOB_WORK_MS", 1);
    let fail_first_mod = env_u64("JOB_FAIL_FIRST_MOD", 0) as i64;
    let max_attempts = env_u16("JOB_MAX_ATTEMPTS", 25) as i16;
    let priority_pattern = parse_priority_pattern();
    let sample_every_s = env_u64("SAMPLE_EVERY_S", 10);
    let latency_window = Duration::from_millis(env_u64("LATENCY_WINDOW_MS", 30_000).max(1));
    let producer_batch_ms = env_u64("PRODUCER_BATCH_MS", 25).max(1);
    let producer_batch_max = env_u64("PRODUCER_BATCH_MAX", 128).max(1) as usize;
    let producer_isolation = producer_isolation();
    let queue_claimers = env_u16("AWA_QUEUE_CLAIMERS", 1).max(1);
    let claim_batch_size = env_u64("AWA_CLAIM_BATCH_SIZE", 512).max(1) as usize;
    // Per-replica connection pool. Sized to cover the steady-state
    // demand: 8 workers × concurrent in-flight + dispatcher + 4 batcher
    // shards + heartbeat + maintenance + producer + depth poller +
    // sampler. Under-sizing surfaces as `pool timed out` errors and a
    // memory build-up because spawned `complete_job` futures pile up
    // holding their captured (job, result, progress_snapshot) state.
    let default_max_connections = (worker_count.saturating_mul(4)).saturating_add(48).max(80);
    let max_connections = env_u32("MAX_CONNECTIONS", default_max_connections);
    let db_name = database_url
        .rsplit('/')
        .next()
        .unwrap_or("awa_bench")
        .to_string();
    let system_name = super::bench_system_name();
    let storage_engine = super::storage_engine_mode();

    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(&database_url)
        .await
        .expect("Failed to connect to database");
    let queue_storage = match storage_engine {
        super::StorageEngineMode::QueueStorage => {
            let storage = super::queue_storage_config_with_receipts_default(true);
            let (store, storage) = if instance_id() == 0 {
                let prepared =
                    super::prepare_queue_storage_with_config(&pool, storage, false).await;
                super::enable_claim_routes(&pool, prepared.0.schema()).await;
                prepared
            } else {
                wait_for_queue_storage_substrate(&pool, &storage).await;
                migrate_if_behind(&pool).await;
                (
                    QueueStorage::new(storage.clone()).expect("Invalid QueueStorageConfig"),
                    storage,
                )
            };
            emit_descriptor(
                &system_name,
                &db_name,
                queue_storage_event_tables(
                    store.schema(),
                    store.queue_slot_count(),
                    store.lease_slot_count(),
                    store.claim_slot_count(),
                ),
            );
            Some((store, storage))
        }
        super::StorageEngineMode::Canonical => {
            super::prepare_canonical(&pool).await;
            emit_descriptor(&system_name, &db_name, canonical_event_tables());
            None
        }
    };
    let _use_lease_claim_receipts = queue_storage
        .as_ref()
        .map(|(_, storage)| storage.lease_claim_receipts)
        .unwrap_or(false);

    // BENCH_QUEUE_COUNT — N>1 round-robins inserts across N queues
    // and registers N Client::queue() workers (with worker_count
    // divided across them, min 1 each). Default 1 keeps the single
    // legacy queue name "awa_longhorizon_bench".
    let queue_count: usize = std::env::var("BENCH_QUEUE_COUNT")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(1);
    let queue_names: Vec<String> = if queue_count == 1 {
        vec!["awa_longhorizon_bench".to_string()]
    } else {
        (0..queue_count)
            .map(|i| format!("awa_longhorizon_bench_{i}"))
            .collect()
    };
    // No clean here — the bench harness starts from a fresh PG, so existing
    // rows are not an issue. For --fast we do see stale rows across runs;
    // that's acceptable for dev iteration.

    let producer_call_latencies = Arc::new(Mutex::new(LatencyWindow::new()));
    let producer_latencies = Arc::new(Mutex::new(LatencyWindow::new()));
    let subscriber_latencies = Arc::new(Mutex::new(LatencyWindow::new()));
    let end_to_end_latencies = Arc::new(Mutex::new(LatencyWindow::new()));
    let completed = Arc::new(AtomicU64::new(0));
    let retryable_failures = Arc::new(AtomicU64::new(0));
    let completed_priority_1 = Arc::new(AtomicU64::new(0));
    let completed_priority_4 = Arc::new(AtomicU64::new(0));
    let completed_original_priority_1 = Arc::new(AtomicU64::new(0));
    let completed_original_priority_4 = Arc::new(AtomicU64::new(0));
    let aged_completions = Arc::new(AtomicU64::new(0));
    let enqueued = Arc::new(AtomicU64::new(0));
    let queue_depth = Arc::new(AtomicU64::new(0));
    // Snapshot of `enqueued` at the moment the depth poller last
    // updated `queue_depth`. The producer uses this to track how many
    // jobs it has inserted since the last poll, so its perceived
    // backlog (`queue_depth + delta`) accounts for inserts that the
    // stale snapshot hasn't observed yet. Closes the depth-target
    // overshoot window between polls.
    let enqueued_at_depth_poll = Arc::new(AtomicU64::new(0));
    let running_depth = Arc::new(AtomicU64::new(0));
    let retryable_depth = Arc::new(AtomicU64::new(0));
    let scheduled_depth = Arc::new(AtomicU64::new(0));
    let producer_target_rate = Arc::new(AtomicU64::new(producer_rate));
    let controls = Arc::new(ScenarioControls::from_env());
    let soak = soak_diagnostics_enabled();
    let duplicates = soak.then(|| Arc::new(DuplicateTracker::new(0, i64::MAX)));
    let point_reads = PointReads::from_env();
    let operator = Operator::from_env(&database_url, &queue_names);

    let worker = LongHorizonWorker {
        work_ms,
        fail_mode: WorkerFailMode::from_env(),
        subscriber_latencies: Arc::clone(&subscriber_latencies),
        end_to_end_latencies: Arc::clone(&end_to_end_latencies),
        completed_counter: Arc::clone(&completed),
        retryable_failures_counter: Arc::clone(&retryable_failures),
        completed_priority_1_counter: Arc::clone(&completed_priority_1),
        completed_priority_4_counter: Arc::clone(&completed_priority_4),
        completed_original_priority_1_counter: Arc::clone(&completed_original_priority_1),
        completed_original_priority_4_counter: Arc::clone(&completed_original_priority_4),
        aged_completion_counter: Arc::clone(&aged_completions),
        controls: Arc::clone(&controls),
        point_reads: point_reads.as_ref().map(|(reads, _)| Arc::clone(reads)),
        operator_starts: operator.as_ref().map(|op| op.starts()),
        fail_align_ms: std::env::var("AWA_FAIL_ALIGN_MS")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .filter(|ms| *ms > 0),
        duplicates: duplicates.clone(),
    };
    let callbacks = CallbackWaits::from_env();

    // LEASE_DEADLINE_MS — per-claim deadline-rescue window in ms.
    // Default = QueueConfig::default().deadline_duration (rescue ON).
    // Set to 0 to disable rescue.
    let deadline_duration = match std::env::var("LEASE_DEADLINE_MS") {
        Ok(v) => match v.parse::<u64>() {
            Ok(0) => Duration::ZERO,
            Ok(ms) => Duration::from_millis(ms),
            Err(_) => QueueConfig::default().deadline_duration,
        },
        Err(_) => QueueConfig::default().deadline_duration,
    };
    // Divide the worker_count across queues so the total active worker
    // pool stays roughly the same as a single-queue run. min 1 worker
    // per queue.
    let per_queue_workers: u32 = ((worker_count as usize) / queue_names.len().max(1)).max(1) as u32;
    // AWA_WEIGHTED_WORKERS=1: weighted mode, one shared pool of
    // `worker_count` permits across every queue (min_workers 0, weight 1;
    // max_workers is ignored in weighted mode).
    let weighted_workers = matches!(
        env_string("AWA_WEIGHTED_WORKERS", "0").as_str(),
        "1" | "true" | "TRUE" | "yes" | "on"
    );
    let mut client_builder =
        Client::builder(pool.clone()).priority_aging_interval(priority_aging_interval());
    if weighted_workers {
        let callback_workers = callbacks.as_ref().map_or(0, |cb| cb.jobs);
        client_builder =
            client_builder.global_max_workers(worker_count.saturating_add(callback_workers));
    }
    if let Some(callbacks) = &callbacks {
        client_builder = client_builder
            .queue(
                CALLBACK_QUEUE,
                callbacks.queue_config(QueueConfig {
                    poll_interval: Duration::from_millis(50),
                    deadline_duration,
                    ..QueueConfig::default()
                }),
            )
            .register_worker(callbacks.worker());
    }
    if let Ok(raw) = std::env::var("AWA_MAX_CONCURRENT_FINALIZES") {
        let limit: usize = raw
            .parse()
            .expect("AWA_MAX_CONCURRENT_FINALIZES must be an integer");
        #[cfg(feature = "finalize_gate")]
        {
            client_builder = client_builder.max_concurrent_finalizes(limit);
        }
        #[cfg(not(feature = "finalize_gate"))]
        panic!(
            "AWA_MAX_CONCURRENT_FINALIZES={limit} needs awa-bench built with \
             AWA_BENCH_FEATURES=finalize_gate against an awa with the finalize gate"
        );
    }
    for q in &queue_names {
        client_builder = client_builder.queue(
            q.as_str(),
            QueueConfig {
                max_workers: per_queue_workers,
                poll_interval: Duration::from_millis(50),
                deadline_duration,
                priority_aging_interval: priority_aging_interval(),
                claimers: queue_claimers,
                claim_batch_size,
                ..QueueConfig::default()
            },
        );
    }
    // awa only routes terminal-failed jobs to `awa.dlq_entries` when
    // the queue's DLQ policy is enabled; the library default is off.
    let dlq_enabled = std::env::var("BENCH_DLQ_ENABLED")
        .ok()
        .map(|v| matches!(v.as_str(), "1" | "true" | "TRUE" | "yes" | "on"))
        .unwrap_or(false);
    let client_builder = client_builder
        // The portable bench is measuring queue behavior, not the cost of
        // refreshing runtime/admin snapshots every few seconds.
        .queue_stats_interval(Duration::from_secs(300))
        .runtime_snapshot_interval(Duration::from_millis(env_u64(
            "AWA_RUNTIME_SNAPSHOT_INTERVAL_MS",
            300_000,
        )))
        .dlq_enabled_by_default(dlq_enabled)
        .register_worker(worker);
    let client = match &queue_storage {
        Some((_, storage)) => client_builder
            .queue_storage(
                storage.clone(),
                super::queue_rotate_interval(),
                super::lease_rotate_interval(),
            )
            .transition_role(TransitionWorkerRole::QueueStorageTarget)
            .build()
            .expect("Failed to build client"),
        None => client_builder
            .canonical_storage()
            .build()
            .expect("Failed to build client"),
    };
    let client = Arc::new(client);
    if let Some((reads, rate)) = &point_reads {
        let read_pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&database_url)
            .await
            .expect("Failed to connect point-read pool");
        reads.spawn(read_pool, *rate, 4);
    }
    if let Some(operator) = &operator {
        operator.spawn(instance_id() == 0);
    }
    let shutdown = Arc::new(AtomicBool::new(false));
    if let Some(callbacks) = &callbacks {
        if instance_id() == 0 {
            callbacks.spawn_enqueue(
                pool.clone(),
                queue_storage.as_ref().map(|(_, storage)| {
                    QueueStorage::new(storage.clone()).expect("Invalid QueueStorageConfig")
                }),
                Arc::clone(&shutdown),
            );
        }
        let resolve_pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database_url)
            .await
            .expect("Failed to connect callback resolve pool");
        callbacks.spawn_resolver(resolve_pool, Arc::clone(&shutdown));
    }
    let pool_sampler = soak.then(|| PoolSampler::spawn(pool.clone(), max_connections));
    if std::env::var("CONSUMER_GATE_FILE").is_ok() {
        let gated_client = Arc::clone(&client);
        let gate_shutdown = Arc::clone(&shutdown);
        tokio::spawn(async move {
            wait_for_consumer_gate(&gate_shutdown).await;
            if !gate_shutdown.load(Ordering::Relaxed) {
                eprintln!("[awa] consumer gate open; starting workers");
                gated_client.start().await.expect("Failed to start client");
            }
        });
    } else {
        client.start().await.expect("Failed to start client");
    }

    // ── Producer ────────────────────────────────────────────────────
    let producer_pool = pool.clone();
    let producer_shutdown = Arc::clone(&shutdown);
    let producer_enqueued = Arc::clone(&enqueued);
    let producer_queue_depth = Arc::clone(&queue_depth);
    let producer_enqueued_at_poll = Arc::clone(&enqueued_at_depth_poll);
    let producer_target_rate_metric = Arc::clone(&producer_target_rate);
    let producer_call_latencies_window = Arc::clone(&producer_call_latencies);
    let producer_latencies_window = Arc::clone(&producer_latencies);
    let padding = payload_padding(payload_bytes.saturating_sub(32) as usize);
    let producer_priority_pattern = priority_pattern.clone();
    let producer_queue_names = queue_names.clone();
    let producer_controls = Arc::clone(&controls);
    // Build the QueueStorage handle once outside the producer loop;
    // the handle is conceptually pool-scoped, not batch-scoped, and
    // re-creating it per batch would be pure allocator pressure at
    // high producer rates.
    let producer_store = queue_storage.as_ref().map(|(_, storage)| {
        QueueStorage::new(storage.clone()).expect("Invalid QueueStorageConfig")
    });
    // Harness-side pacing: when PRODUCER_PACING=harness (the default in
    // this branch), the orchestrator emits "ENQUEUE <n>\n" tokens on
    // this process's stdin. We spawn a blocking reader thread that
    // forwards each n into a tokio mpsc; the producer loop awaits a
    // token instead of running its own credit math. See
    // bench_harness/pacer.py and CONTRIBUTING_ADAPTERS.md "Producer
    // pacing (normative)".
    let pacing_mode = std::env::var("PRODUCER_PACING").unwrap_or_else(|_| "adapter".into());
    let harness_paced = pacing_mode == "harness" && producer_mode == "fixed";
    let token_rx = if harness_paced {
        let (tx, rx) = tokio::sync::mpsc::channel::<usize>(1024);
        std::thread::spawn(move || {
            use std::io::BufRead;
            let stdin = std::io::stdin();
            let lock = stdin.lock();
            for line in lock.lines() {
                let Ok(line) = line else {
                    return;
                };
                let line = line.trim();
                if let Some(rest) = line.strip_prefix("ENQUEUE ") {
                    if let Ok(n) = rest.parse::<usize>() {
                        if n > 0 && tx.blocking_send(n).is_err() {
                            return;
                        }
                    }
                }
            }
        });
        Some(rx)
    } else {
        None
    };

    let producer_handle = tokio::spawn(async move {
        if !producer_enabled() {
            while !producer_shutdown.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            return;
        }
        let mut token_rx = token_rx;
        let mut seq: i64 = i64::from(instance_id()) * PRODUCER_SEQUENCE_STRIDE;
        let mut fixed_rate_credit = 0.0_f64;
        let mut next_tick = tokio::time::Instant::now();
        let mut last_credit_tick = tokio::time::Instant::now();
        while !producer_shutdown.load(Ordering::Relaxed) {
            let batch_size = if producer_mode == "depth-target" {
                producer_target_rate_metric.store(0, Ordering::Relaxed);
                // The depth poller runs at a finite cadence (200 ms),
                // so `queue_depth` is a snapshot, not a live value.
                // Between polls the producer would otherwise read the
                // same stale "depth < target" reading and fire batch
                // after batch — bursting many thousands of inserts on
                // top of an already-at-target queue. Track inserts
                // since the last poll locally so the burst self-
                // throttles inside the stale window.
                let depth = producer_queue_depth.load(Ordering::Relaxed);
                let enqueued_now = producer_enqueued.load(Ordering::Relaxed);
                let enqueued_at_poll = producer_enqueued_at_poll.load(Ordering::Relaxed);
                let inflight_since_poll = enqueued_now.saturating_sub(enqueued_at_poll);
                let effective_depth = depth.saturating_add(inflight_since_poll);
                if effective_depth >= target_depth {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                next_tick = tokio::time::Instant::now();
                last_credit_tick = next_tick;
                ((target_depth - effective_depth) as usize).clamp(1, producer_batch_max)
            } else if let Some(rx) = token_rx.as_mut() {
                // Harness-paced fixed rate: block on next ENQUEUE token.
                let current_rate = read_producer_rate(producer_rate);
                producer_target_rate_metric.store(current_rate, Ordering::Relaxed);
                let n = match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
                    Ok(Some(n)) => n,
                    Ok(None) => {
                        // Pacer closed — drop to adapter-local fallback
                        // for any remaining loop iterations.
                        token_rx = None;
                        continue;
                    }
                    Err(_) => continue, // timeout — re-check shutdown
                };
                // Tokens still buffered in the pipe when the rate drops to
                // zero (e.g. a preload ending) are discarded, not inserted.
                if current_rate == 0 {
                    continue;
                }
                n.min(producer_batch_max)
            } else {
                let current_rate = read_producer_rate(producer_rate);
                producer_target_rate_metric.store(current_rate, Ordering::Relaxed);
                if current_rate == 0 {
                    fixed_rate_credit = 0.0;
                    next_tick = tokio::time::Instant::now();
                    last_credit_tick = next_tick;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                let period = Duration::from_millis(producer_batch_ms);
                next_tick = std::cmp::max(next_tick + period, tokio::time::Instant::now());
                tokio::time::sleep_until(next_tick).await;
                // Credit based on actual wall-clock elapsed, not the
                // nominal period — otherwise any iteration that runs
                // longer than `period` (COPY latency, sample-emission,
                // scheduler stalls) silently under-meters the offered
                // rate. Same shape as pgque-bench's producer credit
                // loop. Pre-fix: a 25 ms period that took 30 ms to
                // execute still credited only 25 ms of jobs, capping
                // the achievable fixed-rate at ~83 % of target on a
                // moderately-loaded host.
                let now = tokio::time::Instant::now();
                let dt_s = now
                    .saturating_duration_since(last_credit_tick)
                    .as_secs_f64();
                last_credit_tick = now;
                fixed_rate_credit += current_rate as f64 * dt_s;
                let whole = fixed_rate_credit.floor() as usize;
                if whole == 0 {
                    continue;
                }
                fixed_rate_credit -= whole as f64;
                whole.min(producer_batch_max)
            };

            let mut next_seq = seq;
            let (params, abandon_tagged) = build_batch_params(
                &producer_queue_names,
                &mut next_seq,
                batch_size,
                &producer_priority_pattern,
                fail_first_mod,
                max_attempts,
                &padding,
                &producer_controls,
            );
            let insert_start = Instant::now();
            let res = match storage_engine {
                super::StorageEngineMode::QueueStorage => {
                    let store = producer_store
                        .as_ref()
                        .expect("queue storage config missing");
                    // awa 0.6.0-alpha.1's queue-storage producer:
                    // direct COPY into ready_entries / deferred_jobs,
                    // ~9% throughput lift at 128 workers vs the older
                    // multi-row INSERT path. Set
                    // AWA_QS_PRODUCER_PATH=batch to A/B back to the
                    // old path for diagnostic comparison.
                    match (
                        producer_isolation,
                        std::env::var("AWA_QS_PRODUCER_PATH").as_deref(),
                    ) {
                        (Some(level), _) => {
                            insert_in_application_transaction(&producer_pool, level, &params).await
                        }
                        (None, Ok("batch")) => {
                            store.enqueue_params_batch(&producer_pool, &params).await
                        }
                        (None, _) => store.enqueue_params_copy(&producer_pool, &params).await,
                    }
                }
                super::StorageEngineMode::Canonical => {
                    insert_many_copy_from_pool(&producer_pool, &params)
                        .await
                        .map(|rows| rows.len())
                }
            };
            match res {
                Ok(_) => {
                    let latency_ms = insert_start.elapsed().as_secs_f64() * 1_000.0;
                    let effective_per_message_ms = latency_ms / batch_size as f64;
                    producer_call_latencies_window
                        .lock()
                        .await
                        .record(latency_ms);
                    let mut guard = producer_latencies_window.lock().await;
                    for _ in 0..batch_size {
                        guard.record(effective_per_message_ms);
                    }
                    drop(guard);
                    producer_enqueued.fetch_add(batch_size as u64, Ordering::Relaxed);
                    producer_controls.record_abandon_tagged(abandon_tagged);
                    seq = next_seq;
                }
                Err(err) => {
                    eprintln!("[awa] producer insert failed: {err:?}");
                }
            }
        }
    });

    // ── Scheduled-herd preload (SCHEDULE_CONTROL_FILE, instance 0) ──
    let herd_handle = {
        let herd_pool = pool.clone();
        let herd_shutdown = Arc::clone(&shutdown);
        let herd_controls = Arc::clone(&controls);
        let herd_queue = queue_names[0].clone();
        let herd_padding = "x".repeat(payload_bytes.saturating_sub(32) as usize);
        let herd_store = queue_storage.as_ref().map(|(_, storage)| {
            QueueStorage::new(storage.clone()).expect("Invalid QueueStorageConfig")
        });
        tokio::spawn(async move {
            if !herd_controls.schedule_enabled() || instance_id() != 0 {
                return;
            }
            while !herd_shutdown.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(command) = herd_controls.poll_herd() else {
                    continue;
                };
                let started = Instant::now();
                herd_controls
                    .schedule_preload_ms
                    .store(-1, Ordering::Relaxed);
                let mut seq: i64 = 0;
                for (size, run_at_ms) in herd_batches(&command) {
                    let run_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(run_at_ms);
                    let params: Vec<InsertParams> = (0..size as i64)
                        .map(|offset| {
                            insert::params_with(
                                &LongHorizonJob {
                                    seq: seq + offset,
                                    produced_at_ms: now_epoch_ms(),
                                    fail_first_attempt: false,
                                    padding: herd_padding.clone(),
                                    fail: None,
                                    fail_attempts: None,
                                    run_at_ms: Some(run_at_ms),
                                    abandon: None,
                                },
                                awa_model::InsertOpts {
                                    queue: herd_queue.clone(),
                                    max_attempts,
                                    run_at,
                                    ..Default::default()
                                },
                            )
                            .expect("failed to build herd params")
                        })
                        .collect();
                    loop {
                        if herd_shutdown.load(Ordering::Relaxed) {
                            return;
                        }
                        let res = match &herd_store {
                            Some(store) => store.enqueue_params_copy(&herd_pool, &params).await,
                            None => insert_many_copy_from_pool(&herd_pool, &params)
                                .await
                                .map(|rows| rows.len()),
                        };
                        match res {
                            Ok(_) => break,
                            Err(err) => {
                                eprintln!("[awa] herd enqueue failed: {err:?}");
                                tokio::time::sleep(Duration::from_millis(200)).await;
                            }
                        }
                    }
                    seq += size as i64;
                    herd_controls
                        .schedule_enqueued
                        .fetch_add(size as u64, Ordering::Relaxed);
                }
                let elapsed_ms = started.elapsed().as_millis() as i64;
                herd_controls
                    .schedule_preload_ms
                    .store(elapsed_ms, Ordering::Relaxed);
                eprintln!(
                    "[awa] herd {}: {seq} jobs enqueued in {:.1}s",
                    command.id,
                    elapsed_ms as f64 / 1000.0
                );
            }
        })
    };

    // ── Queue depth poller ──────────────────────────────────────────
    let depth_pool = pool.clone();
    let depth_shutdown = Arc::clone(&shutdown);
    let depth_handle = {
        let queue_depth = Arc::clone(&queue_depth);
        let running_depth = Arc::clone(&running_depth);
        let retryable_depth = Arc::clone(&retryable_depth);
        let scheduled_depth = Arc::clone(&scheduled_depth);
        let depth_storage = queue_storage.as_ref().map(|(_, storage)| storage.clone());
        // For the depth-target overshoot fix: read enqueued at the
        // same moment we publish queue_depth so the producer can
        // compute its in-flight delta against a consistent snapshot.
        let poll_enqueued = Arc::clone(&enqueued);
        let poll_enqueued_at_poll = Arc::clone(&enqueued_at_depth_poll);
        tokio::spawn(async move {
            if !observer_enabled() {
                while !depth_shutdown.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                return;
            }
            let depth_queue_names = queue_names.clone();
            // BENCH_DEPTH_ROTATE=1 (set by the harness for --queue-count > 1):
            // refresh one queue per tick and report the sum of the last
            // known per-queue values, so observer load stays constant
            // instead of scaling with the queue count.
            let rotate_depth = std::env::var("BENCH_DEPTH_ROTATE").as_deref() == Ok("1")
                && depth_queue_names.len() > 1;
            let mut per_queue_depths: Vec<(u64, u64, u64, u64)> =
                vec![(0, 0, 0, 0); depth_queue_names.len()];
            let mut rotate_cursor: usize = 0;
            // Cache the QueueStorage handle outside the loop; it carries
            // only schema strings and config, but constructing one per
            // poll iteration was unnecessary churn at the previous 200 ms
            // cadence.
            let cached_depth_store: Option<QueueStorage> = match storage_engine {
                super::StorageEngineMode::QueueStorage => depth_storage
                    .clone()
                    .map(|config| QueueStorage::new(config).expect("Invalid QueueStorageConfig")),
                super::StorageEngineMode::Canonical => None,
            };
            while !depth_shutdown.load(Ordering::Relaxed) {
                let mut total_available: u64 = 0;
                let mut total_running: u64 = 0;
                let mut total_retryable: u64 = 0;
                let mut total_scheduled: u64 = 0;
                match storage_engine {
                    super::StorageEngineMode::QueueStorage => {
                        let depth_store = cached_depth_store
                            .as_ref()
                            .expect("queue storage cached_depth_store");
                        let polled: Vec<usize> = if rotate_depth {
                            rotate_cursor = (rotate_cursor + 1) % depth_queue_names.len();
                            vec![rotate_cursor]
                        } else {
                            (0..depth_queue_names.len()).collect()
                        };
                        for &queue_index in &polled {
                            let q = &depth_queue_names[queue_index];
                            let mut queue_depths = (0_u64, 0_u64, 0_u64, 0_u64);
                            // queue_counts_fast: index-only depth probe.
                            // queue_counts (exact) scans done_entries +
                            // lease_claims by queue, both unindexed on
                            // (queue), so it grows multi-second under
                            // load and competes with the worker hot path.
                            match depth_store.queue_counts_fast(&depth_pool, q.as_str()).await {
                                Ok(counts) => {
                                    queue_depths.0 = counts.available as u64;
                                    queue_depths.1 = counts.running as u64;
                                    match sqlx::query_as::<_, (i64, i64)>(super::runtime_sql(&format!(
                                        r#"
                                        SELECT
                                            COALESCE(sum(CASE WHEN state = 'retryable' THEN 1 ELSE 0 END), 0)::bigint AS retryable,
                                            COALESCE(sum(CASE WHEN state = 'scheduled' THEN 1 ELSE 0 END), 0)::bigint AS scheduled
                                        FROM {}.deferred_jobs
                                        WHERE queue = $1
                                        "#,
                                        depth_store.schema()
                                    )))
                                    .bind(q.as_str())
                                    .fetch_one(&depth_pool)
                                    .await
                                    {
                                        Ok((retryable, scheduled)) => {
                                            queue_depths.2 = retryable as u64;
                                            queue_depths.3 = scheduled as u64;
                                        }
                                        Err(err) => {
                                            eprintln!("[awa] deferred depth poll failed for {q}: {err}");
                                        }
                                    }
                                }
                                Err(err) => {
                                    eprintln!("[awa] queue depth poll failed for {q}: {err}");
                                }
                            }
                            per_queue_depths[queue_index] = queue_depths;
                        }
                        for depths in &per_queue_depths {
                            total_available += depths.0;
                            total_running += depths.1;
                            total_retryable += depths.2;
                            total_scheduled += depths.3;
                        }
                        queue_depth.store(total_available, Ordering::Relaxed);
                        running_depth.store(total_running, Ordering::Relaxed);
                        retryable_depth.store(total_retryable, Ordering::Relaxed);
                        scheduled_depth.store(total_scheduled, Ordering::Relaxed);
                        // Pair the depth snapshot with the
                        // total-enqueued reading the producer's delta
                        // tracking is computed against. Publish
                        // AFTER queue_depth so the producer never
                        // sees a delta computed against a stale poll
                        // snapshot.
                        poll_enqueued_at_poll
                            .store(poll_enqueued.load(Ordering::Relaxed), Ordering::Relaxed);
                    }
                    super::StorageEngineMode::Canonical => {
                        for q in &depth_queue_names {
                            match poll_canonical_depths(&depth_pool, q.as_str()).await {
                                Ok((available, running, retryable, scheduled)) => {
                                    total_available += available;
                                    total_running += running;
                                    total_retryable += retryable;
                                    total_scheduled += scheduled;
                                }
                                Err(err) => {
                                    eprintln!(
                                        "[awa] canonical queue depth poll failed for {q}: {err}"
                                    );
                                }
                            }
                        }
                        queue_depth.store(total_available, Ordering::Relaxed);
                        running_depth.store(total_running, Ordering::Relaxed);
                        retryable_depth.store(total_retryable, Ordering::Relaxed);
                        scheduled_depth.store(total_scheduled, Ordering::Relaxed);
                        poll_enqueued_at_poll
                            .store(poll_enqueued.load(Ordering::Relaxed), Ordering::Relaxed);
                    }
                }
                // 200 ms is load-bearing for the depth-target
                // controller. The producer reads `queue_depth` and
                // bursts when below target; a 1 s cadence leaves the
                // producer firing against a stale signal for up to
                // 1 s after workers drain, which overshoots backlog
                // and starves the steady state. Empirically a 5×
                // cadence reduction dropped median throughput from
                // ~9 k jobs/s to ~7.5 k and ~doubled depth on an
                // 8 min smoke. With queue_counts_fast the poll is
                // index-only and cheap, so the original cadence
                // stays.
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
    };

    // ── Sample emitter ──────────────────────────────────────────────
    let sample_shutdown = Arc::clone(&shutdown);
    let sample_enqueued = Arc::clone(&enqueued);
    let sample_completed = Arc::clone(&completed);
    let sample_retryable_failures = Arc::clone(&retryable_failures);
    let sample_completed_priority_1 = Arc::clone(&completed_priority_1);
    let sample_completed_priority_4 = Arc::clone(&completed_priority_4);
    let sample_completed_original_priority_1 = Arc::clone(&completed_original_priority_1);
    let sample_completed_original_priority_4 = Arc::clone(&completed_original_priority_4);
    let sample_aged_completions = Arc::clone(&aged_completions);
    let sample_depth = Arc::clone(&queue_depth);
    let sample_running_depth = Arc::clone(&running_depth);
    let sample_retryable_depth = Arc::clone(&retryable_depth);
    let sample_scheduled_depth = Arc::clone(&scheduled_depth);
    let sample_producer_call_latencies = Arc::clone(&producer_call_latencies);
    let sample_producer_latencies = Arc::clone(&producer_latencies);
    let sample_subscriber_latencies = Arc::clone(&subscriber_latencies);
    let sample_end_to_end_latencies = Arc::clone(&end_to_end_latencies);
    let sample_target_rate = Arc::clone(&producer_target_rate);
    let sample_controls = Arc::clone(&controls);
    let sample_point_reads = point_reads.as_ref().map(|(reads, _)| Arc::clone(reads));
    let sample_operator_starts = operator.as_ref().map(|op| op.starts());
    let sample_callbacks = callbacks.clone();
    let sample_duplicates = duplicates.clone();
    let sample_handle = tokio::spawn(async move {
        // Align first tick to the next wall-clock `sample_every_s` boundary.
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let next_boundary_s = ((now_epoch / sample_every_s) + 1) * sample_every_s;
        let sleep_for = next_boundary_s.saturating_sub(now_epoch);
        tokio::time::sleep(Duration::from_secs(sleep_for)).await;

        let mut last_enqueued: u64 = sample_enqueued.load(Ordering::Relaxed);
        let mut last_completed: u64 = sample_completed.load(Ordering::Relaxed);
        let mut last_retryable_failures: u64 = sample_retryable_failures.load(Ordering::Relaxed);
        let mut last_completed_priority_1: u64 =
            sample_completed_priority_1.load(Ordering::Relaxed);
        let mut last_completed_priority_4: u64 =
            sample_completed_priority_4.load(Ordering::Relaxed);
        let mut last_completed_original_priority_1: u64 =
            sample_completed_original_priority_1.load(Ordering::Relaxed);
        let mut last_completed_original_priority_4: u64 =
            sample_completed_original_priority_4.load(Ordering::Relaxed);
        let mut last_aged_completions: u64 = sample_aged_completions.load(Ordering::Relaxed);
        let mut last_tick = Instant::now();
        let mut ticker = interval_at(
            tokio::time::Instant::now() + Duration::from_secs(sample_every_s),
            Duration::from_secs(sample_every_s),
        );
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let is_producer = producer_enabled();

        while !sample_shutdown.load(Ordering::Relaxed) {
            ticker.tick().await;
            let now = Instant::now();
            let dt = now.duration_since(last_tick).as_secs_f64().max(0.001);
            last_tick = now;

            let enq = sample_enqueued.load(Ordering::Relaxed);
            let cmp = sample_completed.load(Ordering::Relaxed);
            let retryable = sample_retryable_failures.load(Ordering::Relaxed);
            let completed_p1 = sample_completed_priority_1.load(Ordering::Relaxed);
            let completed_p4 = sample_completed_priority_4.load(Ordering::Relaxed);
            let completed_original_p1 =
                sample_completed_original_priority_1.load(Ordering::Relaxed);
            let completed_original_p4 =
                sample_completed_original_priority_4.load(Ordering::Relaxed);
            let aged_completions = sample_aged_completions.load(Ordering::Relaxed);
            let enq_rate = (enq - last_enqueued) as f64 / dt;
            let cmp_rate = (cmp - last_completed) as f64 / dt;
            let retryable_rate = (retryable - last_retryable_failures) as f64 / dt;
            let completed_p1_rate = (completed_p1 - last_completed_priority_1) as f64 / dt;
            let completed_p4_rate = (completed_p4 - last_completed_priority_4) as f64 / dt;
            let completed_original_p1_rate =
                (completed_original_p1 - last_completed_original_priority_1) as f64 / dt;
            let completed_original_p4_rate =
                (completed_original_p4 - last_completed_original_priority_4) as f64 / dt;
            let aged_completion_rate = (aged_completions - last_aged_completions) as f64 / dt;
            last_enqueued = enq;
            last_completed = cmp;
            last_retryable_failures = retryable;
            last_completed_priority_1 = completed_p1;
            last_completed_priority_4 = completed_p4;
            last_completed_original_priority_1 = completed_original_p1;
            last_completed_original_priority_4 = completed_original_p4;
            last_aged_completions = aged_completions;

            let window = latency_window;
            let latency_window_s = latency_window.as_secs_f64();
            let producer_call_latency = {
                let mut guard = sample_producer_call_latencies.lock().await;
                guard.snapshot(window).map(|(a, b, c, _)| (a, b, c))
            };
            let producer_latency = {
                let mut guard = sample_producer_latencies.lock().await;
                guard.snapshot(window).map(|(a, b, c, _)| (a, b, c))
            };
            let subscriber_latency = {
                let mut guard = sample_subscriber_latencies.lock().await;
                guard.snapshot(window).map(|(a, b, c, _)| (a, b, c))
            };
            let end_to_end_latency = {
                let mut guard = sample_end_to_end_latencies.lock().await;
                guard.snapshot(window).map(|(a, b, c, _)| (a, b, c))
            };
            let depth = sample_depth.load(Ordering::Relaxed) as f64;
            let running_depth = sample_running_depth.load(Ordering::Relaxed) as f64;
            let retryable_depth = sample_retryable_depth.load(Ordering::Relaxed) as f64;
            let scheduled_depth = sample_scheduled_depth.load(Ordering::Relaxed) as f64;
            let total_backlog = depth + running_depth + retryable_depth + scheduled_depth;
            let target_rate = sample_target_rate.load(Ordering::Relaxed) as f64;
            let ts = now_iso_ms();

            if is_producer {
                if let Some((p50, p95, p99)) = producer_call_latency {
                    for (metric, value) in [
                        ("producer_call_p50_ms", p50),
                        ("producer_call_p95_ms", p95),
                        ("producer_call_p99_ms", p99),
                    ] {
                        emit(json!({
                            "t": ts,
                            "system": system_name,
                            "instance_id": instance_id(),
                            "kind": "adapter",
                            "subject_kind": "adapter",
                            "subject": "",
                            "metric": metric,
                            "value": value,
                            "window_s": latency_window_s,
                        }));
                    }
                }
                if let Some((p50, p95, p99)) = producer_latency {
                    for (metric, value) in [
                        ("producer_p50_ms", p50),
                        ("producer_p95_ms", p95),
                        ("producer_p99_ms", p99),
                    ] {
                        emit(json!({
                            "t": ts,
                            "system": system_name,
                            "instance_id": instance_id(),
                            "kind": "adapter",
                            "subject_kind": "adapter",
                            "subject": "",
                            "metric": metric,
                            "value": value,
                            "window_s": latency_window_s,
                        }));
                    }
                }
                emit(json!({
                    "t": ts,
                    "system": system_name,
                    "instance_id": instance_id(),
                    "kind": "adapter",
                    "subject_kind": "adapter",
                    "subject": "",
                    "metric": "enqueue_rate",
                    "value": enq_rate,
                    "window_s": sample_every_s as f64,
                }));
                // Cumulative, so a run can compare every job this instance
                // enqueued with the fleet's awa_jobs_completed_total after
                // a drain: a job pruned unclaimed leaves the queue empty
                // too, and only the totals show it.
                emit(json!({
                    "t": ts,
                    "system": system_name,
                    "instance_id": instance_id(),
                    "kind": "adapter",
                    "subject_kind": "adapter",
                    "subject": "",
                    "metric": "jobs_enqueued_total",
                    "value": enq,
                    "window_s": sample_every_s as f64,
                }));
            }

            if let Some((p50, p95, p99)) = subscriber_latency {
                for (metric, value) in [
                    ("subscriber_p50_ms", p50),
                    ("subscriber_p95_ms", p95),
                    ("subscriber_p99_ms", p99),
                    ("claim_p50_ms", p50),
                    ("claim_p95_ms", p95),
                    ("claim_p99_ms", p99),
                ] {
                    emit(json!({
                        "t": ts,
                        "system": system_name,
                        "instance_id": instance_id(),
                        "kind": "adapter",
                        "subject_kind": "adapter",
                        "subject": "",
                        "metric": metric,
                        "value": value,
                        "window_s": latency_window_s,
                    }));
                }
            }
            if let Some((p50, p95, p99)) = end_to_end_latency {
                for (metric, value) in [
                    ("end_to_end_p50_ms", p50),
                    ("end_to_end_p95_ms", p95),
                    ("end_to_end_p99_ms", p99),
                ] {
                    emit(json!({
                        "t": ts,
                        "system": system_name,
                        "instance_id": instance_id(),
                        "kind": "adapter",
                        "subject_kind": "adapter",
                        "subject": "",
                        "metric": metric,
                        "value": value,
                        "window_s": latency_window_s,
                    }));
                }
            }

            let mut diagnostics: Vec<(String, f64)> = maintenance_totals(soak);
            if let Some(sampler) = &pool_sampler {
                diagnostics.extend(sampler.take());
            }
            if let Some(tracker) = &sample_duplicates {
                diagnostics.extend(tracker.metrics());
            }
            let haystack_completed = HAYSTACK_COMPLETED.load(Ordering::Relaxed);
            if haystack_completed > 0 {
                diagnostics.push(("haystack_completed_total".into(), haystack_completed as f64));
                diagnostics.push((
                    "haystack_duplicate_completions_total".into(),
                    haystack_completions()
                        .repeat_completions
                        .load(Ordering::Relaxed) as f64,
                ));
            }
            if let Some(callbacks) = &sample_callbacks {
                diagnostics.extend(
                    callbacks
                        .metrics()
                        .into_iter()
                        .map(|(metric, value)| (metric.to_owned(), value)),
                );
            }
            if let Some(reads) = &sample_point_reads {
                diagnostics.push((
                    "point_read_found_total".into(),
                    reads.found.load(Ordering::Relaxed) as f64,
                ));
                diagnostics.push((
                    "point_read_not_found_total".into(),
                    reads.not_found.load(Ordering::Relaxed) as f64,
                ));
                diagnostics.push((
                    "point_read_errors_total".into(),
                    reads.errors.load(Ordering::Relaxed) as f64,
                ));
                if let Some((p50, p99)) = reads.percentiles() {
                    diagnostics.push(("point_read_p50_ms".into(), p50));
                    diagnostics.push(("point_read_p99_ms".into(), p99));
                }
            }
            if let Some(starts) = &sample_operator_starts {
                diagnostics.extend(
                    starts
                        .metrics()
                        .into_iter()
                        .map(|(metric, value)| (metric.to_owned(), value)),
                );
            }
            for (metric, value) in diagnostics {
                emit(json!({
                    "t": ts,
                    "system": system_name,
                    "instance_id": instance_id(),
                    "kind": "adapter",
                    "subject_kind": "adapter",
                    "subject": "",
                    "metric": metric,
                    "value": value,
                    "window_s": 0.0,
                }));
            }
            for (metric, value, window_s) in sample_controls.metrics(dt, sample_every_s as f64) {
                emit(json!({
                    "t": ts,
                    "system": system_name,
                    "instance_id": instance_id(),
                    "kind": "adapter",
                    "subject_kind": "adapter",
                    "subject": "",
                    "metric": metric,
                    "value": value,
                    "window_s": window_s,
                }));
            }
            for (metric, value, window_s) in [
                ("completion_rate", cmp_rate, sample_every_s as f64),
                (
                    "retryable_failure_rate",
                    retryable_rate,
                    sample_every_s as f64,
                ),
                (
                    "completed_priority_1_rate",
                    completed_p1_rate,
                    sample_every_s as f64,
                ),
                (
                    "completed_priority_4_rate",
                    completed_p4_rate,
                    sample_every_s as f64,
                ),
                (
                    "completed_original_priority_1_rate",
                    completed_original_p1_rate,
                    sample_every_s as f64,
                ),
                (
                    "completed_original_priority_4_rate",
                    completed_original_p4_rate,
                    sample_every_s as f64,
                ),
                (
                    "aged_completion_rate",
                    aged_completion_rate,
                    sample_every_s as f64,
                ),
            ] {
                emit(json!({
                    "t": ts,
                    "system": system_name,
                    "instance_id": instance_id(),
                    "kind": "adapter",
                    "subject_kind": "adapter",
                    "subject": "",
                    "metric": metric,
                    "value": value,
                    "window_s": window_s,
                }));
            }
            if observer_enabled() {
                for (metric, value, window_s) in [
                    ("queue_depth", depth, 0.0),
                    ("running_depth", running_depth, 0.0),
                    ("retryable_depth", retryable_depth, 0.0),
                    ("scheduled_depth", scheduled_depth, 0.0),
                    ("total_backlog", total_backlog, 0.0),
                    ("producer_target_rate", target_rate, 0.0),
                ] {
                    emit(json!({
                        "t": ts,
                        "system": system_name,
                        "instance_id": instance_id(),
                        "kind": "adapter",
                        "subject_kind": "adapter",
                        "subject": system_name,
                        "metric": metric,
                        "value": value,
                        "window_s": window_s,
                    }));
                }
            }
        }
    });

    // ── Wait for SIGTERM / ctrl-c ───────────────────────────────────
    let sig_handler = tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to install signal handler");
    });
    let term_handler = tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            match signal(SignalKind::terminate()) {
                Ok(mut term) => {
                    let _ = term.recv().await;
                }
                Err(_) => {
                    std::future::pending::<()>().await;
                }
            }
        }
        #[cfg(not(unix))]
        {
            std::future::pending::<()>().await;
        }
    });

    tokio::select! {
        _ = sig_handler => {},
        _ = term_handler => {},
    }
    eprintln!("[awa] long_horizon: shutdown signal received");
    shutdown.store(true, Ordering::Relaxed);
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        let _ = producer_handle.await;
        let _ = herd_handle.await;
        let _ = depth_handle.await;
        let _ = sample_handle.await;
    })
    .await;
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        client.shutdown(Duration::from_secs(3)),
    )
    .await;
}
