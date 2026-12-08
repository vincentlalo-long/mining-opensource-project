-- Saved Trino SQL Query Pack for GH Ecosystem Mandatory Analytics (Issue #19)
--
-- Execute any query directly in Superset SQL Lab (http://localhost:8088/sqllab, database "Trino Gold")
-- or over Trino's HTTP /v1/statement API via `make serve` (`src/gh_ecosystem/serving.py:trino`).
-- Avoid repeated `kubectl -n gh exec deploy/trino -- trino --execute ...` calls because deploy/trino
-- runs with a 1536Mi memory limit (-Xmx1G server heap), so extra CLI JVMs can trigger OOM/restarts.
--
-- How to add a new chart:
--   1. Add the Gold table (if new) to GOLD_TABLES and chart spec to CHART_SPECS in src/gh_ecosystem/serving_spec.py.
--   2. Append a matching `-- @query: <key>` block below using the exact chart key.
--   3. Update tests/test_serving.py and rerun `make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0`.
--
-- How to debug a failing dataset or chart:
--   1. Run the matching query below in Superset SQL Lab (or via `python3 -c 'from gh_ecosystem.serving import trino; ...'`).
--   2. If 0 rows or table missing, rerun `make gold CONFIG=config/local.yml` (or `make all`).
--   3. Rerun `make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0` to refresh Superset metadata.
--   4. Check `kubectl -n gh logs deploy/superset --tail=100` for Superset API or Trino connector errors.

-- @query: event_volume_by_type
SELECT
    event_date,
    event_type,
    event_count
FROM iceberg.gold.event_volume_daily
ORDER BY event_date DESC, event_count DESC, event_type ASC;

-- @query: active_repositories_daily
SELECT
    event_date,
    active_repository_count
FROM iceberg.gold.active_repositories_daily
ORDER BY event_date ASC;

-- @query: temporal_activity_hourly
SELECT
    event_date,
    event_hour,
    event_type,
    event_count
FROM iceberg.gold.temporal_activity
ORDER BY event_date DESC, event_hour ASC, event_count DESC;

-- @query: repository_activity_patterns
SELECT
    event_date,
    repo_id,
    event_count,
    unique_contributors,
    push_count,
    issue_count,
    pull_request_count,
    fork_count
FROM iceberg.gold.repository_activity_daily
ORDER BY event_date DESC, event_count DESC, repo_id ASC
LIMIT 50;

-- @query: community_development_daily
SELECT
    event_date,
    repo_id,
    active_contributors,
    new_contributors,
    returning_contributors,
    new_contributor_share
FROM iceberg.gold.community_development_daily
ORDER BY event_date DESC, active_contributors DESC, repo_id ASC
LIMIT 50;

-- @query: contributor_concentration_daily
SELECT
    event_date,
    repo_id,
    top_contributor_share,
    contributor_hhi
FROM iceberg.gold.contributor_concentration_daily
ORDER BY event_date DESC, contributor_hhi DESC, repo_id ASC
LIMIT 50;

-- @query: repository_growth_fast_growth
-- Keeps relative_growth IS NULL rows visible on single-day smoke runs (previous_day_event_count = 0).
-- For multi-day fast-growth alerting, add: WHERE relative_growth >= 1.0 AND event_count >= 20
SELECT
    event_date,
    repo_id,
    event_count,
    previous_day_event_count,
    relative_growth,
    growth_rank
FROM iceberg.gold.repository_growth_daily
ORDER BY event_date DESC, growth_rank ASC, repo_id ASC
LIMIT 50;

-- @query: issue_pr_relationships_daily
SELECT
    event_date,
    repo_id,
    explicit_link_count,
    closing_link_count,
    linked_pr_count,
    linked_issue_count,
    observed_issue_match_count
FROM iceberg.gold.issue_pr_relationships_daily
ORDER BY event_date DESC, explicit_link_count DESC, repo_id ASC
LIMIT 50;
