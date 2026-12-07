"""Unit tests for Owner-B mandatory Gold metrics (pure-Python reference)."""

import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from gh_ecosystem.gold.metrics import (
    MANDATORY_ENTITIES,
    compute_active_repositories_daily,
    compute_contributor_concentration_daily,
    compute_repository_activity_daily,
    compute_temporal_activity,
)
from gh_ecosystem.ingest import load_config


ROOT = Path(__file__).resolve().parents[1]


class MandatoryGoldMetricsTests(unittest.TestCase):
    def test_active_repositories_daily_counts_unique_repos_per_utc_day(self):
        events = [
            {"event_id": "1", "created_at": "2024-01-01T00:05:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            {"event_id": "2", "created_at": "2024-01-01T12:00:00Z", "event_type": "WatchEvent", "repo_id": 10, "actor_id": 2},
            {"event_id": "3", "created_at": "2024-01-01T23:59:00Z", "event_type": "ForkEvent", "repo_id": 20, "actor_id": 3},
            # Offset timestamp crosses midnight into 2024-01-02 UTC
            {
                "event_id": "4",
                "created_at": datetime(2024, 1, 1, 23, 30, tzinfo=timezone(timedelta(hours=-2))),
                "event_type": "PushEvent",
                "repo_id": 10,
                "actor_id": 1,
            },
        ]
        rows = compute_active_repositories_daily(events)
        self.assertEqual(
            rows,
            [
                {"event_date": "2024-01-01", "active_repository_count": 2},
                {"event_date": "2024-01-02", "active_repository_count": 1},
            ],
        )

    def test_temporal_activity_groups_by_utc_date_hour_and_event_type(self):
        events = [
            {"event_id": "1", "created_at": "2024-01-01T00:10:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            {"event_id": "2", "created_at": "2024-01-01T00:45:00Z", "event_type": "PushEvent", "repo_id": 20, "actor_id": 2},
            {"event_id": "3", "created_at": "2024-01-01T00:50:00Z", "event_type": "IssuesEvent", "repo_id": 10, "actor_id": 3},
            {"event_id": "4", "created_at": "2024-01-01T23:05:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            {
                "event_id": "5",
                "created_at": datetime(2024, 1, 2, 7, 15, tzinfo=timezone.utc),
                "event_type": "ForkEvent",
                "repo_id": 30,
                "actor_id": 4,
            },
        ]
        rows = compute_temporal_activity(events)
        self.assertEqual(
            rows,
            [
                {"event_date": "2024-01-01", "event_hour": 0, "event_type": "IssuesEvent", "event_count": 1},
                {"event_date": "2024-01-01", "event_hour": 0, "event_type": "PushEvent", "event_count": 2},
                {"event_date": "2024-01-01", "event_hour": 23, "event_type": "PushEvent", "event_count": 1},
                {"event_date": "2024-01-02", "event_hour": 7, "event_type": "ForkEvent", "event_count": 1},
            ],
        )
        self.assertEqual(sum(r["event_count"] for r in rows), len(events))

    def test_repository_activity_daily_counts_contributors_and_event_types(self):
        events = [
            {"event_id": "1", "created_at": "2024-01-01T01:00:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            {"event_id": "2", "created_at": "2024-01-01T02:00:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            {"event_id": "3", "created_at": "2024-01-01T03:00:00Z", "event_type": "IssuesEvent", "repo_id": 10, "actor_id": 2},
            {"event_id": "4", "created_at": "2024-01-01T04:00:00Z", "event_type": "PullRequestEvent", "repo_id": 10, "actor_id": 3},
            {"event_id": "5", "created_at": "2024-01-01T05:00:00Z", "event_type": "ForkEvent", "repo_id": 10, "actor_id": 4},
            # Non-tracked event type still increments event_count and unique_contributors
            {"event_id": "6", "created_at": "2024-01-01T06:00:00Z", "event_type": "WatchEvent", "repo_id": 10, "actor_id": 5},
            {"event_id": "7", "created_at": "2024-01-02T01:00:00Z", "event_type": "CreateEvent", "repo_id": 20, "actor_id": 1},
        ]
        rows = compute_repository_activity_daily(events)
        self.assertEqual(
            rows,
            [
                {
                    "event_date": "2024-01-01",
                    "repo_id": 10,
                    "event_count": 6,
                    "unique_contributors": 5,
                    "push_count": 2,
                    "issue_count": 1,
                    "pull_request_count": 1,
                    "fork_count": 1,
                },
                {
                    "event_date": "2024-01-02",
                    "repo_id": 20,
                    "event_count": 1,
                    "unique_contributors": 1,
                    "push_count": 0,
                    "issue_count": 0,
                    "pull_request_count": 0,
                    "fork_count": 0,
                },
            ],
        )

    def test_contributor_concentration_daily_share_and_hhi(self):
        events = [
            # Repo 10: single contributor -> share=1.0, HHI=1.0
            {"event_id": "1", "created_at": "2024-01-01T01:00:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            {"event_id": "2", "created_at": "2024-01-01T02:00:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": 1},
            # Repo 20: 4 equal contributors -> share=0.25, HHI=0.25
            {"event_id": "3", "created_at": "2024-01-01T01:00:00Z", "event_type": "PushEvent", "repo_id": 20, "actor_id": 1},
            {"event_id": "4", "created_at": "2024-01-01T02:00:00Z", "event_type": "PushEvent", "repo_id": 20, "actor_id": 2},
            {"event_id": "5", "created_at": "2024-01-01T03:00:00Z", "event_type": "PushEvent", "repo_id": 20, "actor_id": 3},
            {"event_id": "6", "created_at": "2024-01-01T04:00:00Z", "event_type": "PushEvent", "repo_id": 20, "actor_id": 4},
            # Repo 30: skewed 3 vs 1 -> share=0.75, HHI=0.75^2 + 0.25^2 = 0.625
            {"event_id": "7", "created_at": "2024-01-02T01:00:00Z", "event_type": "PushEvent", "repo_id": 30, "actor_id": 1},
            {"event_id": "8", "created_at": "2024-01-02T02:00:00Z", "event_type": "PushEvent", "repo_id": 30, "actor_id": 1},
            {"event_id": "9", "created_at": "2024-01-02T03:00:00Z", "event_type": "IssuesEvent", "repo_id": 30, "actor_id": 1},
            {"event_id": "10", "created_at": "2024-01-02T04:00:00Z", "event_type": "ForkEvent", "repo_id": 30, "actor_id": 2},
        ]
        rows = compute_contributor_concentration_daily(events)
        self.assertEqual(len(rows), 3)
        by_key = {(r["event_date"], r["repo_id"]): r for r in rows}

        self.assertAlmostEqual(by_key[("2024-01-01", 10)]["top_contributor_share"], 1.0)
        self.assertAlmostEqual(by_key[("2024-01-01", 10)]["contributor_hhi"], 1.0)
        self.assertAlmostEqual(by_key[("2024-01-01", 20)]["top_contributor_share"], 0.25)
        self.assertAlmostEqual(by_key[("2024-01-01", 20)]["contributor_hhi"], 0.25)
        self.assertAlmostEqual(by_key[("2024-01-02", 30)]["top_contributor_share"], 0.75)
        self.assertAlmostEqual(by_key[("2024-01-02", 30)]["contributor_hhi"], 0.625)

        # Cross-table reconciliation on the same events
        active_repos = compute_active_repositories_daily(events)
        temporal = compute_temporal_activity(events)
        repo_activity = compute_repository_activity_daily(events)
        self.assertEqual(sum(r["event_count"] for r in temporal), len(events))
        self.assertEqual(sum(r["event_count"] for r in repo_activity), len(events))
        self.assertEqual(sum(r["active_repository_count"] for r in active_repos), len(repo_activity))
        self.assertEqual(len(rows), len(repo_activity))
        for row in rows:
            share = row["top_contributor_share"]
            hhi = row["contributor_hhi"]
            self.assertGreater(share, 0.0)
            self.assertLessEqual(share, 1.0)
            self.assertGreaterEqual(hhi, share * share - 1e-12)
            self.assertLessEqual(hhi, share + 1e-12)

    def test_missing_required_fields_raise_value_error(self):
        with self.assertRaises(ValueError):
            compute_active_repositories_daily([{"event_id": "1", "event_type": "PushEvent", "repo_id": 10}])
        with self.assertRaises(ValueError):
            compute_active_repositories_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "PushEvent"}])
        with self.assertRaises(ValueError):
            compute_temporal_activity([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "  "}])
        with self.assertRaises(ValueError):
            compute_repository_activity_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "PushEvent", "repo_id": 10}])
        with self.assertRaises(ValueError):
            compute_contributor_concentration_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "PushEvent", "actor_id": 1}])
        for bad_id in (True, False, 0, -5, "10"):
            with self.assertRaises(ValueError):
                compute_active_repositories_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "PushEvent", "repo_id": bad_id}])
            with self.assertRaises(ValueError):
                compute_repository_activity_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "PushEvent", "repo_id": 10, "actor_id": bad_id}])
            with self.assertRaises(ValueError):
                compute_contributor_concentration_daily([{"event_id": "1", "created_at": "2024-01-01T00:00:00Z", "event_type": "PushEvent", "repo_id": bad_id, "actor_id": 1}])

    def test_event_contract_lists_all_mandatory_gold_tables_and_columns(self):
        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        gold_by_name = {entry["name"]: entry for entry in contract["gold"]}
        expected = {
            "gold.active_repositories_daily": (["event_date"], ["active_repository_count"]),
            "gold.temporal_activity": (["event_date", "event_hour", "event_type"], ["event_count"]),
            "gold.repository_activity_daily": (
                ["event_date", "repo_id"],
                ["event_count", "unique_contributors", "push_count", "issue_count", "pull_request_count", "fork_count"],
            ),
            "gold.contributor_concentration_daily": (
                ["event_date", "repo_id"],
                ["top_contributor_share", "contributor_hhi"],
            ),
        }
        self.assertEqual([f"gold.{entity}" for entity in MANDATORY_ENTITIES], list(expected.keys()))
        for name, (dimensions, metrics) in expected.items():
            self.assertIn(name, gold_by_name)
            self.assertEqual(gold_by_name[name]["dimensions"], dimensions)
            self.assertEqual(gold_by_name[name]["metrics"], metrics)
            self.assertEqual(gold_by_name[name]["partition"], ["event_date"])


if __name__ == "__main__":
    unittest.main()
