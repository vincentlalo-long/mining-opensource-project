"""Unit tests for community development, issue-to-PR links, and fast-growth ranking."""

import unittest
from pathlib import Path

from gh_ecosystem.gold.community import (
    CLOSING_REF_PATTERN,
    COMMUNITY_TABLE_NAMES,
    ISSUE_REF_PATTERN,
    compute_community_development_daily,
    compute_issue_pr_relationships_daily,
    compute_repository_growth_daily,
    extract_issue_references,
)
from gh_ecosystem.ingest import load_config


ROOT = Path(__file__).resolve().parents[1]


class CommunityUnitTests(unittest.TestCase):
    def test_extract_issue_references_syntax_and_false_positives(self):
        text = (
            "Fixes #12, closes: #34 and mentions #12 again. "
            "Ignore self #99, zero #0, leading #05, hex #aabbcc and #123abc, "
            "url https://example.com/x#55, cross-repo org/repo#66, "
            "word-prefixed v1#77, dash-prefixed foo-bar#78, "
            "huge #99999999999999999999, valid (#88)."
        )
        self.assertEqual(
            extract_issue_references(text, pr_number=99),
            [(12, True), (34, True), (88, False)],
        )
        self.assertEqual(extract_issue_references(None, pr_number=1), [])
        self.assertTrue(ISSUE_REF_PATTERN)
        self.assertTrue(CLOSING_REF_PATTERN)

    def test_extract_issue_references_matches_ascii_java_regex_semantics(self):
        # Spark regexp_extract_all uses java.util.regex.Pattern in default ASCII mode:
        # NBSP is not ASCII \s, and non-ASCII letter before keyword is a word boundary.
        self.assertEqual(extract_issue_references("Fixes\u00a0#12", pr_number=99), [(12, False)])
        self.assertEqual(extract_issue_references("caféfixes #12", pr_number=99), [(12, True)])

    def test_extract_issue_references_rejects_cross_repo_closing_and_css_colors(self):
        self.assertEqual(extract_issue_references("See acme/fixes#42", pr_number=7), [])
        self.assertEqual(extract_issue_references("See acme/closes#42 and Fixes #42", pr_number=7), [(42, True)])
        self.assertEqual(
            extract_issue_references(
                'body { color: #123456; background-color: #333; --primary-color: #654321; fill: #12345678; } '
                '{"color": "#234567"} <font color="#345678">',
                pr_number=7,
            ),
            [],
        )
        self.assertEqual(extract_issue_references("body { color:\n #123456; }", pr_number=7), [])
        self.assertEqual(extract_issue_references("body { border: 1px solid #123456; }", pr_number=7), [])
        self.assertEqual(
            extract_issue_references(
                "body {\n"
                "  border-top: 2px dashed #654321;\n"
                "  outline: 1px dotted #111;\n"
                "  box-shadow: 0 2px 4px #123456, 0 0 1px #654321;\n"
                "  background: linear-gradient(90deg, #111 0%, #222222 100%);\n"
                "  text-shadow: 1px 1px 2px #333333;\n"
                "  filter: drop-shadow(0 2px 4px #444444);\n"
                "}",
                pr_number=7,
            ),
            [],
        )
        self.assertEqual(
            extract_issue_references("body { color: #123456; /* see #789 */ }", pr_number=7),
            [(789, False)],
        )
        self.assertEqual(
            extract_issue_references("body { border: 1px solid #123456 /* see #789 */; }", pr_number=7),
            [(789, False)],
        )
        self.assertEqual(extract_issue_references("color: #123456\n#789", pr_number=7), [(789, False)])
        self.assertEqual(extract_issue_references("Fix border: see #123456", pr_number=7), [(123456, False)])
        self.assertEqual(extract_issue_references("See #123456", pr_number=7), [(123456, False)])
        self.assertEqual(extract_issue_references("Fix button color in #123456", pr_number=7), [(123456, False)])

    def test_issue_pr_relationships_dedup_comments_and_observed_matches(self):
        pr_events = [
            {"created_at": "2024-01-01T01:00:00Z", "repo_id": 10, "pull_request_number": 5, "body": "See #1 and #2"},
            {"created_at": "2024-01-01T02:00:00Z", "repo_id": 10, "pull_request_number": 5, "body": "Fixes #1"},
            {"created_at": "2024-01-01T03:00:00Z", "repo_id": 20, "pull_request_number": 9, "body": "No links"},
        ]
        comments = [
            {
                "created_at": "2024-01-01T04:00:00Z",
                "repo_id": 10,
                "issue_number": 5,
                "comment_body": "Resolves #3 and #5",
                "pull_request_url": "https://api.github.com/repos/a/b/pulls/5",
            },
            # Non-PR issue comment must be ignored:
            {
                "created_at": "2024-01-01T05:00:00Z",
                "repo_id": 10,
                "issue_number": 1,
                "comment_body": "Fixes #99",
                "pull_request_url": None,
            },
        ]
        issues = [
            {"created_at": "2024-01-01T00:30:00Z", "repo_id": 10, "issue_number": 1, "pull_request_url": None},
            # Issue row with pull_request_url set is a PR, not an issue match:
            {
                "created_at": "2024-01-01T00:40:00Z",
                "repo_id": 10,
                "issue_number": 2,
                "pull_request_url": "https://api.github.com/repos/a/b/pulls/2",
            },
        ]
        self.assertEqual(
            compute_issue_pr_relationships_daily(pr_events, comments, issues),
            [{
                "event_date": "2024-01-01",
                "repo_id": 10,
                "explicit_link_count": 3,
                "closing_link_count": 2,
                "linked_pr_count": 1,
                "linked_issue_count": 3,
                "observed_issue_match_count": 1,
            }],
        )

    def test_community_development_new_vs_returning_across_days(self):
        events = [
            {"created_at": "2024-01-01T01:00:00Z", "repo_id": 10, "actor_id": 1},
            {"created_at": "2024-01-01T02:00:00Z", "repo_id": 10, "actor_id": 1},
            {"created_at": "2024-01-01T03:00:00Z", "repo_id": 10, "actor_id": 2},
            {"created_at": "2024-01-02T01:00:00Z", "repo_id": 10, "actor_id": 1},
            {"created_at": "2024-01-02T02:00:00Z", "repo_id": 10, "actor_id": 3},
            # Actor 1 in repo 20 on day 2 is NEW to repo 20:
            {"created_at": "2024-01-02T03:00:00Z", "repo_id": 20, "actor_id": 1},
        ]
        self.assertEqual(
            compute_community_development_daily(events),
            [
                {
                    "event_date": "2024-01-01",
                    "repo_id": 10,
                    "active_contributors": 2,
                    "new_contributors": 2,
                    "returning_contributors": 0,
                    "new_contributor_share": 1.0,
                },
                {
                    "event_date": "2024-01-02",
                    "repo_id": 10,
                    "active_contributors": 2,
                    "new_contributors": 1,
                    "returning_contributors": 1,
                    "new_contributor_share": 0.5,
                },
                {
                    "event_date": "2024-01-02",
                    "repo_id": 20,
                    "active_contributors": 1,
                    "new_contributors": 1,
                    "returning_contributors": 0,
                    "new_contributor_share": 1.0,
                },
            ],
        )

    def test_repository_growth_calendar_gap_ties_and_order_invariance(self):
        events = [
            {"created_at": "2024-01-01T01:00:00Z", "repo_id": 10},
            {"created_at": "2024-01-01T02:00:00Z", "repo_id": 10},
            {"created_at": "2024-01-01T03:00:00Z", "repo_id": 20},
            {"created_at": "2024-01-01T04:00:00Z", "repo_id": 20},
            {"created_at": "2024-01-01T05:00:00Z", "repo_id": 30},
            *[{"created_at": "2024-01-02T01:00:00Z", "repo_id": 10} for _ in range(4)],
            *[{"created_at": "2024-01-02T02:00:00Z", "repo_id": 20} for _ in range(4)],
            *[{"created_at": "2024-01-02T03:00:00Z", "repo_id": 40} for _ in range(10)],
            # Day 3: repo 30 returns after skipping Day 2 -> previous_day_event_count MUST be 0
            {"created_at": "2024-01-03T01:00:00Z", "repo_id": 30},
        ]
        forward = compute_repository_growth_daily(events)
        reversed_order = compute_repository_growth_daily(list(reversed(events)))
        self.assertEqual(forward, reversed_order)
        by_day_repo = {(r["event_date"], r["repo_id"]): r for r in forward}
        # Day 1 (all NULL baseline): ties broken by event_count DESC, repo_id ASC
        self.assertEqual(by_day_repo[("2024-01-01", 10)]["growth_rank"], 1)
        self.assertEqual(by_day_repo[("2024-01-01", 20)]["growth_rank"], 2)
        self.assertEqual(by_day_repo[("2024-01-01", 30)]["growth_rank"], 3)
        # Day 2: positive-baseline repos rank before zero-baseline repo 40
        self.assertEqual(by_day_repo[("2024-01-02", 10)]["growth_rank"], 1)
        self.assertEqual(by_day_repo[("2024-01-02", 20)]["growth_rank"], 2)
        self.assertEqual(by_day_repo[("2024-01-02", 40)]["growth_rank"], 3)
        self.assertIsNone(by_day_repo[("2024-01-02", 40)]["relative_growth"])
        # Day 3 calendar gap check:
        self.assertEqual(by_day_repo[("2024-01-03", 30)]["previous_day_event_count"], 0)
        self.assertIsNone(by_day_repo[("2024-01-03", 30)]["relative_growth"])
        self.assertEqual(by_day_repo[("2024-01-03", 30)]["growth_rank"], 1)

    def test_event_contract_lists_all_owner_c_gold_tables_and_columns(self):
        contract = load_config(ROOT / "src/gh_ecosystem/event_contract_v1.json")
        gold_by_name = {entry["name"]: entry for entry in contract["gold"]}
        self.assertEqual(
            gold_by_name["gold.community_development_daily"]["metrics"],
            ["active_contributors", "new_contributors", "returning_contributors", "new_contributor_share"],
        )
        self.assertEqual(
            gold_by_name["gold.issue_pr_relationships_daily"]["metrics"],
            [
                "explicit_link_count",
                "closing_link_count",
                "linked_pr_count",
                "linked_issue_count",
                "observed_issue_match_count",
            ],
        )
        self.assertEqual(
            gold_by_name["gold.repository_growth_daily"]["metrics"],
            ["event_count", "previous_day_event_count", "relative_growth", "growth_rank"],
        )
        for name in COMMUNITY_TABLE_NAMES:
            self.assertIn(f"gold.{name}", gold_by_name)


if __name__ == "__main__":
    unittest.main()
