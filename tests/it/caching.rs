//! Cache hits, exactness, invalidation and the rules about when the cache may be used.

use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::common::*;

#[tokio::test(flavor = "multi_thread")]
async fn hits_are_byte_identical_to_postgres() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_exact", 200, true).await;
    let c = p.client().await;
    let queries = [
        "SELECT * FROM c_exact ORDER BY id",
        "SELECT grp, count(*), sum(amount), avg(v), max(at), array_agg(id ORDER BY id) FROM c_exact GROUP BY grp ORDER BY grp",
        "SELECT doc, tags, raw, at, amount FROM c_exact WHERE id < 20 ORDER BY id",
        "SELECT jsonb_agg(doc ORDER BY id) FROM c_exact",
        "SELECT id FROM c_exact WHERE false",
    ];
    for (i, q) in queries.iter().enumerate() {
        let want_bin = raw_rows(&d.query(*q, &[]).await.unwrap());
        let want_txt = simple_rows(&d, q).await;
        // extended protocol, binary results: first a fill, then a hit
        assert_eq!(
            raw_rows(&c.query(*q, &[]).await.unwrap()),
            want_bin,
            "fill differs: {q}"
        );
        p.wait_fills((2 * i + 1) as u64).await;
        let hits = p.hits();
        assert_eq!(
            raw_rows(&c.query(*q, &[]).await.unwrap()),
            want_bin,
            "hit differs: {q}"
        );
        assert_eq!(p.hits(), hits + 1, "expected a hit: {q}; {}", p.why());
        // simple protocol, text results
        assert_eq!(
            simple_rows(&c, q).await,
            want_txt,
            "fill differs (text): {q}"
        );
        p.wait_fills((2 * i + 2) as u64).await;
        assert_eq!(
            simple_rows(&c, q).await,
            want_txt,
            "hit differs (text): {q}"
        );
        assert_eq!(p.hits(), hits + 2, "expected a text hit: {q}; {}", p.why());
    }
}

/// A fill queues a re-read of the session's settings right behind the query. A client that
/// sends its next request as soon as the fill's response arrives must still get a hit:
/// the proxy used to mark the session idle before storing the settings it had read, so
/// a request arriving in between skipped the cache.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_right_after_a_fill_can_hit() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_fill_then_hit", 50, true).await;
    let c = p.client().await;
    for i in 0..200u64 {
        let q = format!("SELECT grp, sum(v) + {i} FROM c_fill_then_hit GROUP BY grp ORDER BY grp");
        simple_rows(&c, &q).await;
        p.wait_fills(i + 1).await;
        let hits = p.hits();
        simple_rows(&c, &q).await;
        assert_eq!(
            p.hits(),
            hits + 1,
            "request {i} right after its fill missed; {}",
            p.why()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_invalidate_immediately() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_inv", 100, true).await;
    let c = p.client().await;
    let q = "SELECT sum(v) FROM c_inv";
    let sum = |rows: Vec<Vec<Option<String>>>| rows[0][0].clone().unwrap();
    assert_eq!(sum(simple_rows(&c, q).await), "5050");
    p.wait_fills(1).await;
    assert_eq!(sum(simple_rows(&c, q).await), "5050");
    assert_eq!(p.hits(), 1);

    // A write from another connection that never touched the proxy.
    d.execute("UPDATE c_inv SET v = v + 1 WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(sum(simple_rows(&c, q).await), "5051");
    // A write through the proxy, in a transaction.
    c.batch_execute("BEGIN; DELETE FROM c_inv WHERE id = 100; COMMIT")
        .await
        .unwrap();
    assert_eq!(sum(simple_rows(&c, q).await), "4951");
    // INSERT ... ON CONFLICT, COPY and TRUNCATE.
    d.execute(
        "INSERT INTO c_inv (id, grp, v) VALUES (1, 'x', 0) ON CONFLICT (id) DO UPDATE SET v = 1000",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(sum(simple_rows(&c, q).await), "5949");
    d.batch_execute("TRUNCATE c_inv").await.unwrap();
    assert_eq!(simple_rows(&c, q).await[0][0], None);
    assert_eq!(p.app.shared.stats.invalidated.load(Ordering::Relaxed), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_statements_and_parameters() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_prep", 100, true).await;
    let c = p.client().await;
    let st = c
        .prepare("SELECT count(*) FROM c_prep WHERE grp = $1 AND v > $2")
        .await
        .unwrap();
    let n = |r: tokio_postgres::Row| r.get::<_, i64>(0);
    assert_eq!(n(c.query_one(&st, &[&"g1", &10i64]).await.unwrap()), 18);
    p.wait_fills(1).await;
    assert_eq!(n(c.query_one(&st, &[&"g1", &10i64]).await.unwrap()), 18);
    assert_eq!(p.hits(), 1, "same parameters hit");
    assert_eq!(
        n(c.query_one(&st, &[&"g1", &50i64]).await.unwrap()),
        10,
        "other parameters are a separate entry"
    );
    assert_eq!(p.hits(), 1);
    // The statement still works for uncached use after hits, and after being closed.
    drop(st);
    let st2 = c
        .prepare("SELECT count(*) FROM c_prep WHERE grp = $1 AND v > $2")
        .await
        .unwrap();
    assert_eq!(n(c.query_one(&st2, &[&"g1", &10i64]).await.unwrap()), 18);
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_rules() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_txn", 10, true).await;
    let c = p.client().await;
    let q = "SELECT v FROM c_txn WHERE id = 1";
    let v = |rows: Vec<Vec<Option<String>>>| rows[0][0].clone().unwrap();
    assert_eq!(v(simple_rows(&c, q).await), "1");
    p.wait_fills(1).await;

    // READ COMMITTED transaction that has not written: cache is used.
    c.batch_execute("BEGIN").await.unwrap();
    let h = p.hits();
    assert_eq!(v(simple_rows(&c, q).await), "1");
    assert_eq!(p.hits(), h + 1);
    // ... a commit elsewhere is visible to the next statement, as in Postgres.
    d.execute("UPDATE c_txn SET v = 2 WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(v(simple_rows(&c, q).await), "2");
    // ... after this transaction writes, it must see its own uncommitted write.
    c.batch_execute("UPDATE c_txn SET v = 3 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v(simple_rows(&c, q).await), "3");
    c.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(v(simple_rows(&c, q).await), "2");

    // REPEATABLE READ: never served from cache, and keeps its snapshot.
    crate::gaps::warm(&p, &c, q).await;
    c.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    let h = p.hits();
    assert_eq!(v(simple_rows(&c, q).await), "2");
    d.execute("UPDATE c_txn SET v = 4 WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(
        v(simple_rows(&c, q).await),
        "2",
        "repeatable read keeps its snapshot"
    );
    assert_eq!(p.hits(), h, "no cache use under REPEATABLE READ");
    c.batch_execute("COMMIT").await.unwrap();
    assert_eq!(v(simple_rows(&c, q).await), "4");

    // Session default isolation changed with SET: no cache use either.
    c.batch_execute("SET default_transaction_isolation = 'serializable'")
        .await
        .unwrap();
    let h = p.hits();
    simple_rows(&c, q).await;
    simple_rows(&c, q).await;
    assert_eq!(p.hits(), h);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_safe_queries_are_cached() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_safe", 10, true).await;
    table(&d, "c_plain", 10, false).await;
    d.batch_execute("CREATE OR REPLACE VIEW c_view AS SELECT * FROM c_safe")
        .await
        .unwrap();
    let c = p.client().await;
    for q in [
        "SELECT now(), count(*) FROM c_safe",
        "SELECT count(*) FROM c_safe WHERE at < 'now'",
        "SELECT * FROM c_safe WHERE id = 1 FOR UPDATE",
        "SELECT count(*) FROM c_plain",
        "SELECT count(*) FROM c_view",
        "SELECT random(), id FROM c_safe",
    ] {
        c.batch_execute("BEGIN").await.unwrap();
        simple_rows(&c, q).await;
        simple_rows(&c, q).await;
        c.batch_execute("COMMIT").await.unwrap();
    }
    // 'now' as a bound parameter value
    let st = c
        .prepare("SELECT count(*) FROM c_safe WHERE at < $1::text::timestamptz")
        .await
        .unwrap();
    c.query(&st, &[&"now"]).await.unwrap();
    c.query(&st, &[&"now"]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(p.hits(), 0);
    assert_eq!(p.fills(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tier_survives_restart() {
    let d = direct().await;
    table(&d, "c_disk", 50, true).await;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = base_config();
    cfg.cache.disk_path = Some(dir.path().to_string_lossy().into());
    cfg.cache.disk_capacity = 64 << 20;
    let q = "SELECT sum(amount) FROM c_disk";
    {
        let p = proxy_from(cfg.clone(), None).await;
        let c = p.client().await;
        simple_rows(&c, q).await;
        p.wait_fills(1).await;
        p.app.shutdown().await;
    }
    let p = proxy_from(cfg.clone(), None).await;
    let c = p.client().await;
    let want = simple_rows(&d, q).await;
    assert_eq!(simple_rows(&c, q).await, want);
    assert_eq!(
        p.hits(),
        1,
        "served from the disk tier after restart (and validated)"
    );
    // ... and still invalidated by writes made while it was down.
    p.app.shutdown().await;
    drop(p);
    d.execute("UPDATE c_disk SET amount = 0 WHERE id = 1", &[])
        .await
        .unwrap();
    let p = proxy_from(cfg, Some(dir)).await;
    let c = p.client().await;
    assert_eq!(simple_rows(&c, q).await, simple_rows(&d, q).await);
    assert_eq!(
        p.hits(),
        0,
        "a write while the proxy was down invalidates the stored result"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_mode_compares_hits_with_postgres() {
    let p = proxy_with(|c| c.cache.verify_sample_rate = 1.0).await;
    let d = direct().await;
    table(&d, "c_verify", 30, true).await;
    let c = p.client().await;
    let q = "SELECT grp, sum(v) FROM c_verify GROUP BY grp";
    let want = simple_rows(&d, q).await;
    simple_rows(&c, q).await;
    p.wait_fills(1).await;
    for _ in 0..3 {
        assert_eq!(simple_rows(&c, q).await, want);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = &p.app.shared.stats;
    assert_eq!(s.verify_ok.load(Ordering::Relaxed), 3);
    assert_eq!(s.verify_mismatch.load(Ordering::Relaxed), 0);
}

/// A write that commits between a hit's validation and the verify re-run changes the
/// re-run's result. That is a race, not a stale hit, and must not count as a mismatch
/// (which would turn caching off for the table for an hour).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verify_mode_ignores_writes_racing_the_rerun() {
    let p = std::sync::Arc::new(
        proxy_with(|c| {
            c.cache.verify_sample_rate = 1.0;
            c.cache.invalidation_cooldown = Duration::ZERO;
        })
        .await,
    );
    let d = direct().await;
    table(&d, "c_verify_race", 16, true).await;
    let stop = std::time::Instant::now() + Duration::from_secs(4);
    let writer = tokio::spawn(async move {
        while std::time::Instant::now() < stop {
            d.batch_execute("UPDATE c_verify_race SET v = v + 1 WHERE id = 1")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
    });
    let mut readers = Vec::new();
    for _ in 0..4 {
        let p = p.clone();
        readers.push(tokio::spawn(async move {
            let c = p.client().await;
            while std::time::Instant::now() < stop {
                simple_rows(&c, "SELECT sum(v) FROM c_verify_race").await;
            }
        }));
    }
    writer.await.unwrap();
    for r in readers {
        r.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let s = &p.app.shared.stats;
    let (ok, raced, bad) = (
        s.verify_ok.load(Ordering::Relaxed),
        s.verify_raced.load(Ordering::Relaxed),
        s.verify_mismatch.load(Ordering::Relaxed),
    );
    eprintln!("verify race: {ok} ok, {raced} raced, {bad} mismatches");
    // Over a network nearly every re-run can race the writer; raced counts as verified.
    assert!(ok + raced > 0, "some hits should have been verified");
    assert_eq!(
        bad, 0,
        "writes racing the re-run were reported as mismatches"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn kill_switch() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_kill", 10, true).await;
    let c = p.client().await;
    let q = "SELECT sum(v) FROM c_kill";
    simple_rows(&c, q).await;
    p.wait_fills(1).await;
    p.app.shared.enabled.store(false, Ordering::Relaxed);
    simple_rows(&c, q).await;
    assert_eq!(p.hits(), 0);
    p.app.shared.enabled.store(true, Ordering::Relaxed);
    simple_rows(&c, q).await;
    assert_eq!(p.hits(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_misses_run_once() {
    let p = proxy().await;
    let d = direct().await;
    table(&d, "c_herd", 10, true).await;
    // Slow query: everyone arrives while the first is still running.
    let q = "SELECT count(*), pg_catalog.max(v) FROM c_herd, generate_series(1, 300000) g";
    let mut clients = Vec::new();
    for _ in 0..8 {
        clients.push(p.client().await);
    }
    // Warm each session's settings so all are cache-eligible.
    for c in &clients {
        simple_rows(c, "SELECT 1").await;
    }
    let futs = clients.iter().map(|c| simple_rows(c, q));
    let results = futures::future::join_all(futs).await;
    assert!(results.windows(2).all(|w| w[0] == w[1]));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (f, h) = (p.fills(), p.hits());
    let bypass = format!("{:?}", p.app.shared.stats.invalidated);
    assert_eq!((f, h), (1, 7), "one session should run the query and the others reuse it (fills, hits); invalidated={bypass}");
}

/// min_query_time is about the time Postgres spends, not the distance to it. Behind a
/// 20 ms round trip a primary-key lookup takes 20 ms as the proxy sees it; it must still
/// count as cheap and stop being filled. The first batch can fill a few: a timed run that
/// queued behind other tests looks slow, and the average needs a few runs to come down.
#[tokio::test(flavor = "multi_thread")]
async fn min_query_time_excludes_the_network_round_trip() {
    let p = slow_proxy(Duration::from_millis(10), |c| {
        c.cache.min_query_time = Duration::from_millis(3);
    })
    .await;
    let d = direct().await;
    table(&d, "c_rtt", 100, true).await;
    let c = p.client().await;
    let lookups = |ids: std::ops::RangeInclusive<i32>| {
        let c = &c;
        async move {
            for id in ids {
                c.query("SELECT v FROM c_rtt WHERE id = $1", &[&id])
                    .await
                    .unwrap();
            }
        }
    };
    lookups(1..=12).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let warm = p.fills();
    lookups(13..=24).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let fills = p.fills() - warm;
    eprintln!(
        "rtt {:?}, fills {warm} then {fills}",
        p.app.shared.validator.rtt()
    );
    assert!(
        fills <= 2,
        "a 20 ms round trip made a cheap lookup look slow: {fills} of 12 filled"
    );
}

/// A fill's query goes out in the same write as its snapshot read, so its time is measured
/// from the snapshot's response, which already excludes the round trip. Subtracting the
/// round trip again timed fills behind a 20 ms round trip at about 0 ms, and after a few
/// fills a 10 ms statement counted as cheaper than min_query_time and stopped being cached.
#[tokio::test(flavor = "multi_thread")]
async fn fills_behind_a_slow_network_keep_their_query_time() {
    let p = slow_proxy(Duration::from_millis(10), |c| {
        c.cache.min_query_time = Duration::from_millis(3);
    })
    .await;
    let d = direct().await;
    table(&d, "c_rtt_fill", 100, true).await;
    let q = "SELECT count(*) FROM c_rtt_fill t, generate_series(1, 4000 + $1) g WHERE g % 7 <> t.id % 7";
    let started = std::time::Instant::now();
    d.query(q, &[&0i32]).await.unwrap();
    let direct_time = started.elapsed();
    let c = p.client().await;
    let st = c.prepare(q).await.unwrap();
    // The first run is timed, not filled; every later variant should be a fill.
    for v in 1..=12i32 {
        c.query(&st, &[&v]).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let fills = p.fills();
    eprintln!("query {direct_time:?} direct, {fills} of 11 variants filled");
    assert!(
        direct_time >= Duration::from_millis(5),
        "test query too fast: {direct_time:?}"
    );
    assert!(fills >= 10, "only {fills} of 11 variants were filled");
}

/// A cache check reads the changelog through its index, whatever the changelog's size.
/// validate() plans generically, and the generic plan for "any entry newer than the
/// snapshot" used to be a sequential scan: every check read every entry, so checks got
/// slower the more a busy table had been written within changelog.retention.
#[tokio::test(flavor = "multi_thread")]
async fn validation_does_not_scan_the_changelog() {
    let dsn = isolated_db("shadow_changelog_size").await;
    let mut c = connect_dsn(&dsn).await;
    table(&c, "c_big_log", 10, true).await;
    c.batch_execute(
        "TRUNCATE pgshadow.changelog;
         INSERT INTO pgshadow.changelog (rel, xid) SELECT 1, g::text::xid8 FROM generate_series(1, 200000) g;
         ANALYZE pgshadow.changelog;",
    )
    .await
    .unwrap();
    // The proxy's check connections create the boot token settings_hash() needs.
    c.batch_execute("SELECT pgshadow.boot_token()")
        .await
        .unwrap();
    let tx = c.transaction().await.unwrap();
    let valid: i64 = tx
        .query_one(
            "SELECT count(*) FROM (SELECT st.fp, pgshadow.catalog_epoch() AS ep, pgshadow.settings_hash() AS sh,
                                          pg_current_snapshot()::text AS snap
                                   FROM pgshadow.rel_state('public.c_big_log'::regclass) st) x,
                 LATERAL pgshadow.validate(ARRAY[1], ARRAY['public.c_big_log'::regclass::oid], ARRAY[x.fp], ARRAY[x.snap],
                                           ARRAY[current_user::text], ARRAY[NULL::text], ARRAY['c_big_log'],
                                           ARRAY['\"$user\", public'], ARRAY[x.ep], ARRAY[x.sh], ARRAY[''], x.sh) v
             WHERE v.valid",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let scanned: i64 = tx
        .query_one(
            "SELECT seq_tup_read FROM pg_stat_xact_user_tables WHERE relid = 'pgshadow.changelog'::regclass",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    tx.commit().await.unwrap();
    assert_eq!(valid, 1, "the check itself should pass");
    assert!(
        scanned < 1000,
        "a cache check read {scanned} changelog entries sequentially"
    );
}

/// 16 clients run 10 hits each of one cached GROUP BY on `name`. Returns the mean hit time.
async fn concurrent_hits(p: std::sync::Arc<Proxy>, name: &str) -> Duration {
    let d = direct().await;
    table(&d, name, 100, true).await;
    let q = format!("SELECT grp, sum(v) FROM {name} GROUP BY grp ORDER BY grp");
    let c = p.client().await;
    c.query(&q, &[]).await.unwrap();
    p.wait_fills(1).await;
    let hits_before = p.hits();
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let (p, q) = (p.clone(), q.clone());
        tasks.push(tokio::spawn(async move {
            let c = p.client().await;
            let st = c.prepare(&q).await.unwrap();
            let started = std::time::Instant::now();
            for _ in 0..10 {
                c.query(&st, &[]).await.unwrap();
            }
            started.elapsed() / 10
        }));
    }
    let mut total = Duration::ZERO;
    for t in tasks {
        total += t.await.unwrap();
    }
    let hits = p.hits() - hits_before;
    assert!(hits >= 150, "expected hits, got {hits}");
    total / 16
}

/// Behind a 50 ms round trip, a hit costs one round trip to Postgres, also with many
/// clients at once: check batches are pipelined, so hits don't wait for a check
/// connection to come back first. (On a loaded CI runner a check batch takes about 4 ms,
/// so a shorter round trip leaves too little room between one and two round trips.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hits_take_one_round_trip_behind_a_slow_network() {
    let p = std::sync::Arc::new(slow_proxy(Duration::from_millis(25), |_| {}).await);
    let rtt = p.app.shared.validator.rtt();
    let mean = concurrent_hits(p.clone(), "c_rtt_hits").await;
    let depth = p.app.shared.validator.pipeline_depth();
    eprintln!("rtt {rtt:?}, mean hit {mean:?}, pipeline depth {depth}");
    assert!(depth > 1, "expected pipelined checks at {rtt:?}");
    assert!(
        mean < rtt * 3 / 2,
        "a hit took {mean:?} at a round trip of {rtt:?}"
    );
}

/// Next to Postgres, checks aren't pipelined: small batches would each pay the fixed
/// cost of a check, where waiting for the previous batch costs less.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checks_are_not_pipelined_on_a_fast_network() {
    let p = std::sync::Arc::new(proxy().await);
    // The first ping lands within a second of startup.
    for _ in 0..50 {
        if !p.app.shared.validator.rtt().is_zero() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    concurrent_hits(p.clone(), "c_fast_hits").await;
    let rtt = p.app.shared.validator.rtt();
    let depth = p.app.shared.validator.pipeline_depth();
    eprintln!("rtt {rtt:?}, pipeline depth {depth}");
    // Depth is round trip / (2 x batch time), and batch time is floored at 0.2 ms. A
    // loaded CI runner can measure 1.5 ms to Postgres on loopback; that isn't a fast
    // network any more and depth 3 is the right answer there.
    if rtt >= Duration::from_micros(800) {
        eprintln!("skipped: loopback round trip of {rtt:?} is not a fast network");
        return;
    }
    assert_eq!(depth, 1, "pipelined at a round trip of {rtt:?}");
}

/// Behind a 20 ms round trip, a miss costs one round trip to Postgres: the fill's
/// snapshot travels with the query instead of in a round trip of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_miss_takes_one_round_trip_behind_a_slow_network() {
    let p = slow_proxy(Duration::from_millis(10), |c| {
        c.cache.table_state_ttl = Duration::from_secs(30);
    })
    .await;
    let rtt = p.app.shared.validator.rtt();
    let d = direct().await;
    table(&d, "c_rtt_miss", 100, true).await;
    let c = p.client().await;
    let st = c
        .prepare("SELECT count(*), sum(v) FROM c_rtt_miss WHERE id > $1")
        .await
        .unwrap();
    // The first fill also reads table state and checks names; later ones reuse both.
    c.query(&st, &[&0i32]).await.unwrap();
    p.wait_fills(1).await;
    let mut times = Vec::new();
    for id in 1..=5i32 {
        let started = std::time::Instant::now();
        c.query(&st, &[&id]).await.unwrap();
        times.push(started.elapsed());
    }
    p.wait_fills(6).await;
    times.sort();
    let median = times[2];
    eprintln!("rtt {rtt:?}, miss times {times:?}");
    assert!(
        median < rtt * 3 / 2,
        "a miss took {median:?} at a round trip of {rtt:?}"
    );
}
