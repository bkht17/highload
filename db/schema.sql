-- PostgreSQL schema of the leaderboard (SIS #3). Redis keeps the rankings for fast reads;
-- PostgreSQL is the system of record: every accepted match, each player's best result per period
-- (what Redis is rebuilt from) and player profiles. Idempotent: safe to apply on every deploy.

-- Profiles, read to show names next to ranks. Looked up by primary key only.
CREATE TABLE IF NOT EXISTS players (
    user_id    bigint      PRIMARY KEY,
    username   text        NOT NULL,
    avatar_url text,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Every accepted match result, append-only, one partition per UTC day of played_at:
--   * the history query names a time range, so the planner skips (prunes) all other partitions;
--   * retention drops a whole day in milliseconds instead of DELETE-ing millions of rows.
-- A unique key of a partitioned table must contain the partition key, because each partition
-- enforces it only for its own rows. played_at belongs to the match, so (game_id, match_id,
-- played_at) is still one row per match; the match_id check itself is done in Redis (SIS #2).
CREATE TABLE IF NOT EXISTS score_events (
    game_id   text        NOT NULL,
    match_id  text        NOT NULL,
    user_id   bigint      NOT NULL,
    score     bigint      NOT NULL,
    played_at timestamptz NOT NULL,
    PRIMARY KEY (game_id, match_id, played_at)
) PARTITION BY RANGE (played_at);

-- The history query: one player's latest matches. Equality columns first, then the sort column,
-- so the index yields rows already in the requested order and LIMIT stops after a few entries.
-- Created on the parent, it is created on every partition, present and future.
CREATE INDEX IF NOT EXISTS score_events_player_history_idx
    ON score_events (game_id, user_id, played_at DESC);

-- Best result per player, window and period: the durable copy of the Redis ZSETs, in the same
-- composite encoding. The primary key serves both the upsert and the rebuild of one period
-- (a range scan on its prefix), so no second index is paid for on this write-heavy table.
CREATE TABLE IF NOT EXISTS best_scores (
    game_id     text   NOT NULL,
    time_window text   NOT NULL,
    period      text   NOT NULL,
    user_id     bigint NOT NULL,
    composite   bigint NOT NULL,
    PRIMARY KEY (game_id, time_window, period, user_id)
);

-- Creates the daily partitions of score_events from first_day to last_day, both included.
-- Called by every service instance at start-up and then every hour (src/leaderboard/partitions.py).
CREATE OR REPLACE FUNCTION ensure_score_partitions(first_day date, last_day date)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    day date;
BEGIN
    -- Instances that start together would otherwise race on CREATE TABLE.
    PERFORM pg_advisory_xact_lock(hashtext('score_events partitions'));
    FOR day IN SELECT generate_series(first_day, last_day, interval '1 day')::date LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF score_events FOR VALUES FROM (%L) TO (%L)',
            'score_events_' || to_char(day, 'YYYYMMDD'),
            day::timestamp AT TIME ZONE 'UTC',
            (day + 1)::timestamp AT TIME ZONE 'UTC'
        );
    END LOOP;
END;
$$;

-- Retention: drops the partitions of the days before `cutoff` and returns how many were dropped.
-- Dropping a partition is a metadata change; DELETE would rewrite and later vacuum every row.
CREATE OR REPLACE FUNCTION drop_score_partitions_before(cutoff date)
RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE
    partition_name text;
    dropped integer := 0;
BEGIN
    FOR partition_name IN
        SELECT child.relname
        FROM pg_inherits
        JOIN pg_class child ON child.oid = pg_inherits.inhrelid
        WHERE pg_inherits.inhparent = 'score_events'::regclass
          AND child.relname < 'score_events_' || to_char(cutoff, 'YYYYMMDD')
    LOOP
        EXECUTE format('DROP TABLE %I', partition_name);
        dropped := dropped + 1;
    END LOOP;
    RETURN dropped;
END;
$$;
