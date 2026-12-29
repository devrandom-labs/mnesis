//! Row bloat with and without the autovacuum settings this crate recommends.
//!
//! Each fixture starts its own server and drives the real store with two
//! workloads at once: projections that keep advancing their checkpoints, and a
//! job queue that enqueues, claims and deletes state-table rows. It then reports
//! what `PostgreSQL` holds. `default` removes every autovacuum setting, including
//! those migration 9 gives `state_entries`; `tuned` has migration 9 and
//! `tuning/autovacuum.sql`.
//!
//! `autovacuum_naptime` is one second instead of one minute, so a short run
//! compares the thresholds and not the wait between worker launches.
//!
//! ```sh
//! nix develop -c cargo bench -p mnesis-postgres --features projection --bench autovacuum
//! ```
#![allow(
    clippy::unwrap_used,
    clippy::print_stdout,
    reason = "native benchmark that reports to the terminal"
)]

#[path = "../tests/support/cluster.rs"]
mod cluster;
#[path = "../tests/support/limits.rs"]
mod limits;

use std::collections::VecDeque;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mnesis::Version;
use mnesis_postgres::PostgresStore;
use mnesis_store::checkpoint::{CheckpointMode, CheckpointStore, CheckpointWrite};
use mnesis_store::table::{ExpiryTick, StateTableStore, TableBatch, TableKey};
use mnesis_store::{PendingBatch, RawEventStore, StreamKey, pending_envelope};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use tokio::task::JoinSet;
use tokio::time::sleep;

use cluster::Cluster;

const PROJECTORS: u32 = 8;
const QUEUES: u32 = 4;
const JOBS_PER_BATCH: u64 = 16;
const BACKLOG_BATCHES: usize = 64;
const PORT: u16 = 55_439;

/// Advance `checkpoints` checkpoints in turn, one new event per turn.
async fn project(store: PostgresStore, worker: u32, checkpoints: u32, until: Instant) -> u64 {
    let stream = StreamKey::from_bytes(format!("events-{worker}"));
    let mut saved: Vec<(StreamKey, Option<NonZeroU64>)> = (0..checkpoints)
        .map(|index| {
            (
                StreamKey::from_bytes(format!("checkpoint-{worker}-{index}")),
                None,
            )
        })
        .collect();
    let state = vec![7_u8; 256];
    let mut head: Option<Version> = None;
    let mut commits = 0_u64;
    while Instant::now() < until {
        let next = head.map_or(Version::INITIAL, |version| version.next().unwrap());
        let event = pending_envelope(next)
            .event_type("Advanced")
            .payload(vec![1])
            .build()
            .unwrap();
        let position = store
            .append(&stream, head, PendingBatch::new(&[event]).unwrap())
            .await
            .unwrap();
        head = Some(next);
        for (id, revision) in &mut saved {
            let write = CheckpointWrite {
                expected: *revision,
                schema_version: NonZeroU32::MIN,
                position,
                state: &state,
                mode: CheckpointMode::Advance,
            };
            *revision = Some(store.commit_checkpoint(id, write).await.unwrap());
            commits = commits.checked_add(1).unwrap();
        }
    }
    commits
}

fn job(ordinal: u64) -> TableKey {
    TableKey::try_from_slice(&ordinal.to_be_bytes()).unwrap()
}

/// Enqueue a batch, claim the oldest batch by moving its expiry, delete it.
async fn queue(store: PostgresStore, worker: u32, until: Instant) -> u64 {
    let table = StreamKey::from_bytes(format!("queue-{worker}"));
    let value = Bytes::from(vec![9_u8; 256]);
    let mut waiting: VecDeque<Vec<u64>> = VecDeque::new();
    let mut next = 0_u64;
    let mut jobs = 0_u64;
    while Instant::now() < until {
        let end = next.checked_add(JOBS_PER_BATCH).unwrap();
        let mut enqueue = TableBatch::builder();
        for ordinal in next..end {
            enqueue.put(
                job(ordinal),
                value.clone(),
                Some(ExpiryTick::from_raw(ordinal)),
            );
        }
        store
            .commit_table_batch(&table, &enqueue.build().unwrap())
            .await
            .unwrap();
        waiting.push_back((next..end).collect());
        next = end;
        if waiting.len() <= BACKLOG_BATCHES {
            continue;
        }
        let claimed = waiting.pop_front().unwrap();
        let mut claim = TableBatch::builder();
        let mut finish = TableBatch::builder();
        for &ordinal in &claimed {
            claim.put(job(ordinal), value.clone(), Some(ExpiryTick::from_raw(end)));
            finish.delete(job(ordinal));
        }
        store
            .commit_table_batch(&table, &claim.build().unwrap())
            .await
            .unwrap();
        store
            .commit_table_batch(&table, &finish.build().unwrap())
            .await
            .unwrap();
        jobs = jobs.checked_add(JOBS_PER_BATCH).unwrap();
    }
    jobs
}

/// Highest dead-row count seen for a table until `until`.
async fn peak_dead(control: PgPool, table: &'static str, until: Instant) -> i64 {
    let mut peak = 0;
    while Instant::now() < until {
        let dead: i64 = sqlx::query_scalar(
            "SELECT n_dead_tup FROM pg_stat_all_tables \
             WHERE schemaname = 'mnesis' AND relname = $1",
        )
        .bind(table)
        .fetch_one(&control)
        .await
        .unwrap();
        peak = peak.max(dead);
        sleep(Duration::from_millis(250)).await;
    }
    peak
}

async fn fixture(checkpoints: u32, tuned: bool, duration: Duration) {
    let cluster = Cluster::initialize();
    cluster.launch(&format!(
        "-k {} -p {PORT} -c listen_addresses='' -c autovacuum_naptime=1s",
        cluster.socket().display()
    ));
    let options = PgConnectOptions::new()
        .host(cluster.socket().to_str().unwrap())
        .port(PORT)
        .username("mnesis")
        .database("postgres")
        .ssl_mode(PgSslMode::Disable);
    let pool = limits::pool_options()
        .max_connections(24)
        .connect_with(options)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    if tuned {
        PostgresStore::tune_autovacuum(&pool).await.unwrap();
    } else {
        // Opening validates these settings, so remove them afterwards.
        sqlx::query(
            "ALTER TABLE mnesis.state_entries RESET (autovacuum_vacuum_scale_factor, \
             autovacuum_vacuum_threshold, autovacuum_analyze_scale_factor, \
             autovacuum_analyze_threshold)",
        )
        .execute(&pool)
        .await
        .unwrap();
    }

    let until = Instant::now().checked_add(duration).unwrap();
    let mut projectors = JoinSet::new();
    for worker in 0..PROJECTORS {
        let share = checkpoints.div_ceil(PROJECTORS);
        projectors.spawn(project(store.clone(), worker, share, until));
    }
    let mut queues = JoinSet::new();
    for worker in 0..QUEUES {
        queues.spawn(queue(store.clone(), worker, until));
    }
    let (checkpoint_dead, entry_dead) = tokio::join!(
        peak_dead(pool.clone(), "checkpoints", until),
        peak_dead(pool.clone(), "state_entries", until),
    );
    let commits: u64 = projectors.join_all().await.into_iter().sum();
    let jobs: u64 = queues.join_all().await.into_iter().sum();

    let settings = if tuned { "tuned" } else { "default" };
    for (table, writes, dead) in [
        ("checkpoints", commits, checkpoint_dead),
        ("state_entries", jobs, entry_dead),
    ] {
        let (rows, heap, indexes, vacuums, hot): (i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT CASE relname WHEN 'checkpoints' \
                 THEN (SELECT count(*) FROM mnesis.checkpoints) \
                 ELSE (SELECT count(*) FROM mnesis.state_entries) END, \
             pg_table_size(relid) / 1024, pg_indexes_size(relid) / 1024, autovacuum_count, \
             100 * n_tup_hot_upd / greatest(n_tup_upd, 1) \
             FROM pg_stat_all_tables WHERE schemaname = 'mnesis' AND relname = $1",
        )
        .bind(table)
        .fetch_one(&pool)
        .await
        .unwrap();
        println!(
            "| {table} | {rows} | {settings} | {writes} | {dead} | {heap} KiB | {indexes} KiB \
             | {hot}% | {vacuums} |"
        );
    }
    drop(store);
    pool.close().await;
}

#[tokio::main]
async fn main() {
    let seconds = std::env::var("MNESIS_AUTOVACUUM_SECONDS")
        .map_or(12, |value| value.parse::<u64>().unwrap());
    let duration = Duration::from_secs(seconds);
    println!("{seconds} s per fixture; writes are checkpoint commits or finished jobs\n");
    println!(
        "| table | rows | settings | writes | peak dead rows | heap | indexes | HOT | vacuums |"
    );
    println!("|---|---:|---|---:|---:|---:|---:|---:|---:|");
    for checkpoints in [16, 4_000] {
        for tuned in [false, true] {
            fixture(checkpoints, tuned, duration).await;
        }
    }
}
