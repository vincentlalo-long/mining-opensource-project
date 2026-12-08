"""Unit tests for Trino/Superset serving orchestration reading Spark-written Iceberg gold."""

import base64
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from gh_ecosystem import serving


class ServingTests(unittest.TestCase):
    def test_sql_literal_escapes_single_quotes(self):
        self.assertEqual(serving.sql_literal("Push'Event"), "'Push''Event'")

    def test_trino_queries_http_via_superset_without_exec_in_trino_pod(self):
        captured = {}

        def fake_run(command, input_text=None):
            captured["command"] = command
            captured["input_text"] = input_text
            return "15\t153619\t1"

        with mock.patch.object(serving, "run", side_effect=fake_run):
            out = serving.trino("SELECT 1")

        self.assertEqual(out, "15\t153619\t1")
        self.assertIn("deploy/superset", captured["command"])
        self.assertNotIn("deploy/trino", captured["command"])
        self.assertNotIn("trino", captured["command"])
        self.assertEqual(captured["input_text"], "SELECT 1")

    def test_verify_gold_in_trino_reads_spark_table_without_ddl_or_insert(self):
        from gh_ecosystem import serving_spec
        sql_calls = []

        def fake_trino(sql):
            sql_calls.append(sql)
            if "coalesce(sum(event_count)" in sql:
                return "15\t153619\t1"
            return "10\t1"

        with mock.patch.object(serving, "trino", side_effect=fake_trino):
            result = serving.verify_gold_in_trino("2024-01-01-0")

        self.assertEqual(result["rows"], 15)
        self.assertEqual(result["event_count"], 153619)
        self.assertEqual(result["dates"], 1)
        self.assertEqual(len(sql_calls), 8)
        self.assertEqual(set(result["tables"]), {t["table_name"] for t in serving_spec.GOLD_TABLES})
        for sql in sql_calls:
            self.assertIn("WHERE event_date = DATE '2024-01-01'", sql)
            self.assertNotIn("INSERT", sql)
            self.assertNotIn("CREATE TABLE", sql)

    def test_verify_gold_in_trino_fails_when_any_gold_table_is_empty(self):
        with self.assertRaises(ValueError):
            serving.verify_gold_in_trino("2024-01-01-00")

        def fake_trino(sql):
            if "contributor_concentration_daily" in sql:
                return "0\t0"
            return "15\t153619\t1" if "coalesce(sum(event_count)" in sql else "10\t1"

        with mock.patch.object(serving, "trino", side_effect=fake_trino):
            with self.assertRaisesRegex(RuntimeError, r"contributor_concentration_daily.*make gold"):
                serving.verify_gold_in_trino("2024-01-01-0")

    def test_verify_query_pack_in_trino_executes_every_saved_query_and_rejects_empty(self):
        from gh_ecosystem import serving_spec
        sql_calls = []

        def fake_trino(sql):
            sql_calls.append(sql)
            return "15"

        with mock.patch.object(serving, "trino", side_effect=fake_trino):
            counts = serving.verify_query_pack_in_trino()

        expected_keys = {c["key"] for c in serving_spec.CHART_SPECS}
        self.assertEqual(set(counts), expected_keys)
        self.assertEqual(len(sql_calls), 8)
        self.assertTrue(all(v == 15 for v in counts.values()))

        def fail_growth(sql):
            return "0" if "repository_growth_daily" in sql else "5"

        with mock.patch.object(serving, "trino", side_effect=fail_growth):
            with self.assertRaisesRegex(RuntimeError, "repository_growth_fast_growth"):
                serving.verify_query_pack_in_trino()

        with tempfile.TemporaryDirectory() as tmp:
            incomplete = Path(tmp) / "incomplete.sql"
            incomplete.write_text("-- @query: event_volume_by_type\nSELECT 1\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "missing"):
                serving.verify_query_pack_in_trino(incomplete)

    def test_bootstrap_superset_streams_spec_via_stdin_and_decodes_marker(self):
        from gh_ecosystem import serving_spec
        captured = {}
        payload = {"database_id": 1, "dataset_id": 1, "chart_id": 1, "chart_rows": 15, "charts": {}}
        encoded = base64.b64encode(json.dumps(payload).encode()).decode()

        def fake_run(command, input_text=None):
            captured["command"] = command
            captured["input_text"] = input_text
            return f"noise\nSERVING_BOOTSTRAP_JSON={encoded}"

        with mock.patch.object(serving, "run", side_effect=fake_run):
            self.assertEqual(serving.bootstrap_superset(), payload)

        self.assertFalse(any("SUPERSET_BOOTSTRAP_SPEC_B64" in a for a in captured["command"]))
        self.assertLess(sum(len(a) for a in captured["command"]), 512)
        envelope = json.loads(captured["input_text"])
        self.assertEqual(envelope["spec"], serving_spec.build_bootstrap_spec())
        self.assertIn("def provision(", envelope["script"])

        with mock.patch.object(serving, "run", return_value="no marker here"):
            with self.assertRaises(RuntimeError):
                serving.bootstrap_superset()

    def test_bootstrap_loader_executes_script_with_spec_from_stdin(self):
        script = (
            "import json\n"
            "assert __name__ == '__main__'\n"
            "print('GOT=' + json.dumps(BOOTSTRAP_SPEC, sort_keys=True))\n"
        )
        envelope = json.dumps({"script": script, "spec": {"dashboard": "ok", "count": 8}})
        completed = subprocess.run(
            [sys.executable, "-c", serving._BOOTSTRAP_LOADER],
            input=envelope,
            text=True,
            capture_output=True,
            check=True,
        )
        self.assertEqual(completed.stdout.strip(), 'GOT={"count": 8, "dashboard": "ok"}')

    def test_serve_writes_issue_19_evidence_and_fails_on_empty_chart(self):
        from gh_ecosystem import serving_spec
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "results").mkdir()
            config_path = root / "config" / "local.yml"
            config_path.parent.mkdir()
            config_path.write_text(
                json.dumps({"iceberg": {"file_format": "parquet"}}),
                encoding="utf-8",
            )

            charts_ok = {
                c["key"]: {
                    "chart_id": i + 1,
                    "slice_name": c["slice_name"],
                    "table_name": c["table_name"],
                    "chart_url": f"http://localhost:8088/explore/?slice_id={i + 1}",
                    "chart_rows": 15,
                    "chart_sample": [{"x": 1}],
                }
                for i, c in enumerate(serving_spec.CHART_SPECS)
            }
            superset_payload = {
                "database_id": 1,
                "datasets": {t["table_name"]: i + 1 for i, t in enumerate(serving_spec.GOLD_TABLES)},
                "dashboard_id": 1,
                "dashboard_slug": serving_spec.DASHBOARD_SLUG,
                "dashboard_url": f"http://localhost:8088/superset/dashboard/{serving_spec.DASHBOARD_SLUG}/",
                "charts": charts_ok,
                "dataset_id": 1,
                "chart_id": 1,
                "chart_url": "http://localhost:8088/explore/?slice_id=1",
                "chart_rows": 15,
            }
            trino_payload = {
                "rows": 15,
                "event_count": 153619,
                "dates": 1,
                "tables": {t["table_name"]: {"rows": 15, "dates": 1} for t in serving_spec.GOLD_TABLES},
            }
            query_pack_payload = {c["key"]: 15 for c in serving_spec.CHART_SPECS}

            with (
                mock.patch.object(serving, "ROOT", root),
                mock.patch.object(serving, "verify_gold_in_trino", return_value=trino_payload) as verify_mock,
                mock.patch.object(serving, "verify_query_pack_in_trino", return_value=query_pack_payload) as qp_mock,
                mock.patch.object(serving, "bootstrap_superset", return_value=superset_payload),
            ):
                evidence = serving.serve(config_path, "2024-01-01-0")

            verify_mock.assert_called_once_with(hour="2024-01-01-0")
            qp_mock.assert_called_once_with()
            saved = json.loads((root / "results" / "issue_19_serving.json").read_text(encoding="utf-8"))
            self.assertEqual(saved, evidence)
            self.assertEqual(saved["issue"], "https://github.com/vincentlalo-long/mining-opensource-project/issues/19")
            self.assertEqual(saved["config"], "config/local.yml")
            self.assertEqual(saved["dashboard_url"], superset_payload["dashboard_url"])
            self.assertEqual(saved["query_pack"], query_pack_payload)
            self.assertEqual(saved["trino"]["tables"], trino_payload["tables"])
            self.assertEqual(saved["status"], "complete")
            self.assertFalse((root / "results" / "issue_14_serving.json").exists())

            bad_charts = {k: dict(v) for k, v in charts_ok.items()}
            bad_charts["repository_growth_fast_growth"]["chart_rows"] = 0
            bad_superset = {**superset_payload, "charts": bad_charts}
            with (
                mock.patch.object(serving, "ROOT", root),
                mock.patch.object(serving, "verify_gold_in_trino", return_value=trino_payload),
                mock.patch.object(serving, "verify_query_pack_in_trino", return_value=query_pack_payload),
                mock.patch.object(serving, "bootstrap_superset", return_value=bad_superset),
            ):
                with self.assertRaisesRegex(RuntimeError, "repository_growth_fast_growth"):
                    serving.serve(config_path, "2024-01-01-0")


class ServingSpecTests(unittest.TestCase):
    def test_gold_tables_and_charts_match_event_contract_v1(self):
        from gh_ecosystem import serving_spec
        contract = json.loads((serving.ROOT / "src/gh_ecosystem/event_contract_v1.json").read_text(encoding="utf-8"))
        contract_tables = {entry["name"].removeprefix("gold.") for entry in contract["gold"]}
        spec_tables = {entry["table_name"] for entry in serving_spec.GOLD_TABLES}
        chart_tables = {entry["table_name"] for entry in serving_spec.CHART_SPECS}
        self.assertEqual(spec_tables, contract_tables)
        self.assertEqual(chart_tables, contract_tables)
        self.assertEqual(len(serving_spec.CHART_SPECS), 8)
        self.assertEqual(len({c["slice_name"] for c in serving_spec.CHART_SPECS}), 8)
        self.assertEqual(serving_spec.CHART_SPECS[0]["slice_name"], "Gold event volume by type")

    def test_growth_chart_and_query_do_not_filter_out_null_relative_growth(self):
        from gh_ecosystem import serving_spec
        growth = next(c for c in serving_spec.CHART_SPECS if c["table_name"] == "repository_growth_daily")
        serialized = json.dumps(growth).upper()
        self.assertNotIn("IS_NOT_NULL", serialized)
        self.assertNotIn("IS NOT NULL", serialized)
        adhoc = growth["params_template"].get("adhoc_filters", [])
        self.assertFalse(any(f.get("subject") == "relative_growth" for f in adhoc))

    def test_all_charts_bind_event_date_for_time_filter(self):
        from gh_ecosystem import serving_spec
        for chart in serving_spec.CHART_SPECS:
            params = chart["params_template"]
            query = chart["query_template"]["queries"][0]
            self.assertEqual(params.get("granularity_sqla"), "event_date", msg=chart["key"])
            self.assertEqual(params.get("time_range"), "No filter", msg=chart["key"])
            self.assertEqual(query.get("granularity"), "event_date", msg=chart["key"])
            self.assertEqual(query.get("time_range"), "No filter", msg=chart["key"])
            temporal = [
                f for f in params.get("adhoc_filters", [])
                if f.get("operator") == "TEMPORAL_RANGE" and f.get("subject") == "event_date"
            ]
            self.assertEqual(len(temporal), 1, msg=chart["key"])
            self.assertEqual(temporal[0].get("comparator"), "No filter", msg=chart["key"])

    def test_time_series_charts_use_chronological_order_and_sufficient_limits(self):
        from gh_ecosystem import serving_spec
        by_key = {c["key"]: c for c in serving_spec.CHART_SPECS}
        self.assertEqual(by_key["event_volume_by_type"]["params_template"].get("xAxisLabelRotation"), 45)
        active_repos = by_key["active_repositories_daily"]
        self.assertEqual(active_repos["query_template"]["queries"][0]["orderby"], [["event_date", True]])
        self.assertGreaterEqual(active_repos["params_template"]["row_limit"], 1000)

        hourly = by_key["temporal_activity_hourly"]
        self.assertEqual(hourly["query_template"]["queries"][0]["orderby"], [["event_hour", True]])
        self.assertGreaterEqual(hourly["params_template"]["row_limit"], 1000)
        self.assertEqual(hourly["params_template"].get("x_axis_sort_series"), "name")
        self.assertTrue(hourly["params_template"].get("x_axis_sort_series_ascending"))

    def test_repo_table_charts_preserve_daily_grain_for_multiday_accuracy(self):
        from gh_ecosystem import serving_spec
        repo_charts = [c for c in serving_spec.CHART_SPECS if c["supports_repo_filter"]]
        self.assertEqual(len(repo_charts), 5)
        for chart in repo_charts:
            self.assertEqual(chart["params_template"]["groupby"], ["event_date", "repo_id"], msg=chart["key"])
            self.assertEqual(chart["query_template"]["queries"][0]["columns"], ["event_date", "repo_id"], msg=chart["key"])

    def test_native_filters_scope_repo_id_strictly_to_repo_charts(self):
        from gh_ecosystem import serving_spec
        dataset_ids = {t["table_name"]: i + 1 for i, t in enumerate(serving_spec.GOLD_TABLES)}
        chart_ids = {c["key"]: i + 10 for i, c in enumerate(serving_spec.CHART_SPECS)}
        filters = serving_spec.build_native_filters(dataset_ids, chart_ids)
        by_type = {f["filterType"]: f for f in filters}
        self.assertEqual(set(by_type), {"filter_time", "filter_select"})
        self.assertEqual(set(by_type["filter_time"]["chartsInScope"]), set(chart_ids.values()))
        self.assertEqual(by_type["filter_time"]["scope"]["excluded"], [])
        repo_charts = {chart_ids[c["key"]] for c in serving_spec.CHART_SPECS if c["supports_repo_filter"]}
        non_repo_charts = {chart_ids[c["key"]] for c in serving_spec.CHART_SPECS if not c["supports_repo_filter"]}
        self.assertEqual(len(repo_charts), 5)
        self.assertEqual(len(non_repo_charts), 3)
        self.assertEqual(set(by_type["filter_select"]["chartsInScope"]), repo_charts)
        self.assertEqual(set(by_type["filter_select"]["scope"]["excluded"]), non_repo_charts)

    def test_dashboard_position_json_places_all_8_charts_in_valid_grid(self):
        from gh_ecosystem import serving_spec
        entries = [{"key": c["key"], "chart_id": i + 1, "slice_name": c["slice_name"]} for i, c in enumerate(serving_spec.CHART_SPECS)]
        pos = serving_spec.build_dashboard_position_json(entries)
        self.assertEqual(pos["DASHBOARD_VERSION_KEY"], "v2")
        chart_nodes = [v for k, v in pos.items() if k.startswith("CHART-")]
        self.assertEqual(len(chart_nodes), 8)
        self.assertEqual({n["meta"]["chartId"] for n in chart_nodes}, set(range(1, 9)))
        self.assertTrue(all(n["meta"]["width"] == 6 for n in chart_nodes))

    def test_query_pack_covers_all_gold_tables_and_contract_columns(self):
        from gh_ecosystem import serving_spec
        queries = serving_spec.load_query_pack(serving.ROOT / serving_spec.QUERY_PACK_PATH)
        expected_keys = {c["key"] for c in serving_spec.CHART_SPECS}
        self.assertEqual(set(queries), expected_keys)
        for chart in serving_spec.CHART_SPECS:
            sql = queries[chart["key"]]
            self.assertIn(f"iceberg.gold.{chart['table_name']}", sql)
            self.assertNotIn(";", sql)
            self.assertTrue(sql.lstrip().upper().startswith(("SELECT", "WITH")))
        # Review Focus #1: fast-growth query must still return rows on single-day smoke hour
        growth_sql = queries["repository_growth_fast_growth"].upper()
        self.assertNotIn("RELATIVE_GROWTH IS NOT NULL", growth_sql)
        self.assertIn("ORDER BY", growth_sql)

    def test_load_query_pack_rejects_duplicate_and_empty_queries(self):
        from gh_ecosystem import serving_spec
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "dup.sql"
            bad.write_text("-- @query: a\nSELECT 1;\n-- @query: a\nSELECT 2;\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                serving_spec.load_query_pack(bad)
            empty = Path(tmp) / "empty.sql"
            empty.write_text("-- @query: a\n-- only comment\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                serving_spec.load_query_pack(empty)


class FakeSupersetAPI:
    def __init__(self, *, empty_chart_name=None):
        self.empty_chart_name = empty_chart_name
        self.databases = {}
        self.datasets = {}
        self.charts = {}
        self.dashboards = {}
        self.refreshed_datasets = []
        self._next_id = {"database": 1, "dataset": 1, "chart": 1, "dashboard": 1}

    def __call__(self, method, path, **kwargs):
        payload = kwargs.get("json") or {}
        if path.startswith("/api/v1/database/"):
            return self._handle_collection(method, path, payload, self.databases, "database")
        if path.startswith("/api/v1/dataset/"):
            if path.endswith("/refresh") and method == "PUT":
                ds_id = int(path.split("/")[4])
                self.refreshed_datasets.append(ds_id)
                return {}
            return self._handle_dataset(method, path, payload)
        if path.startswith("/api/v1/chart/"):
            if "/data/" in path and method == "GET":
                chart_id = int(path.split("/")[4])
                chart = self.charts[chart_id]
                if chart["slice_name"] == self.empty_chart_name:
                    return {"result": [{"data": []}]}
                return {"result": [{"data": [{"row": 1}]}]}
            return self._handle_collection(method, path, payload, self.charts, "chart")
        if path.startswith("/api/v1/dashboard/"):
            return self._handle_collection(method, path, payload, self.dashboards, "dashboard")
        raise AssertionError(f"Unexpected API call: {method} {path}")

    def _handle_dataset(self, method, path, payload):
        if method == "GET" and path.startswith("/api/v1/dataset/?"):
            return {"result": list(self.datasets.values())}
        if method == "GET":
            ds_id = int(path.split("/")[4])
            return {"id": ds_id, "result": self.datasets[ds_id]}
        if method == "POST":
            ds_id = self._next_id["dataset"]
            self._next_id["dataset"] += 1
            record = {
                "id": ds_id,
                "database": {"id": payload["database"]},
                "database_id": payload["database"],
                "schema": payload["schema"],
                "table_name": payload["table_name"],
                "main_dttm_col": None,
                "columns": [
                    {
                        "id": ds_id * 10 + 1,
                        "column_name": "event_date",
                        "is_dttm": False,
                        "type": "DATE",
                        "type_generic": 2,
                        "created_on": "2026-12-07T00:00:00",
                        "changed_on": "2026-12-07T00:00:00",
                    },
                    {
                        "id": ds_id * 10 + 2,
                        "column_name": "repo_id",
                        "is_dttm": False,
                        "type": "BIGINT",
                        "type_generic": 0,
                        "created_on": "2026-12-07T00:00:00",
                        "changed_on": "2026-12-07T00:00:00",
                    },
                ],
            }
            self.datasets[ds_id] = record
            return {"id": ds_id, "result": record}
        if method == "PUT":
            ds_id = int(path.split("/")[4])
            allowed_col_fields = {
                "advanced_data_type", "column_name", "description", "expression", "extra",
                "filterable", "groupby", "id", "is_active", "is_dttm", "python_date_format",
                "type", "uuid", "verbose_name",
            }
            for col in payload.get("columns", []):
                unknown = set(col) - allowed_col_fields
                if unknown:
                    raise RuntimeError(f"PUT {path} -> 422: Unknown field(s): {sorted(unknown)}")
            self.datasets[ds_id].update(payload)
            return {"id": ds_id, "result": self.datasets[ds_id]}
        raise AssertionError(f"Unsupported dataset method: {method} {path}")

    def _handle_collection(self, method, path, payload, store, kind):
        if method == "GET" and "?" in path:
            return {"result": list(store.values())}
        if method == "POST":
            item_id = self._next_id[kind]
            self._next_id[kind] += 1
            record = {"id": item_id, **payload}
            store[item_id] = record
            return {"id": item_id, "result": record}
        if method == "PUT":
            item_id = int(path.split("/")[4])
            store[item_id].update(payload)
            return {"id": item_id, "result": store[item_id]}
        raise AssertionError(f"Unsupported {kind} call: {method} {path}")


class SupersetBootstrapTests(unittest.TestCase):
    def _load_bootstrap(self):
        spec = importlib.util.spec_from_file_location("superset_bootstrap", serving.ROOT / "k8s/superset/bootstrap.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def test_provision_links_all_charts_and_is_idempotent_on_rerun(self):
        bootstrap = self._load_bootstrap()
        from gh_ecosystem import serving_spec
        fake_api = FakeSupersetAPI()
        spec = serving_spec.build_bootstrap_spec()
        first = bootstrap.provision(fake_api, spec)
        second = bootstrap.provision(fake_api, spec)

        self.assertEqual(first["dashboard_id"], second["dashboard_id"])
        self.assertEqual(first["datasets"], second["datasets"])
        self.assertEqual(
            {k: v["chart_id"] for k, v in first["charts"].items()},
            {k: v["chart_id"] for k, v in second["charts"].items()},
        )
        self.assertEqual(len(fake_api.databases), 1)
        self.assertEqual(len(fake_api.datasets), 8)
        self.assertEqual(len(fake_api.charts), 8)
        self.assertEqual(len(fake_api.dashboards), 1)
        for chart in fake_api.charts.values():
            self.assertEqual(chart["dashboards"], [first["dashboard_id"]])
        dash = fake_api.dashboards[first["dashboard_id"]]
        pos = json.loads(dash["position_json"])
        meta = json.loads(dash["json_metadata"])
        self.assertEqual(len([k for k in pos if k.startswith("CHART-")]), 8)
        self.assertEqual(len(meta["native_filter_configuration"]), 2)
        self.assertNotIn("__DATASET_ID:", dash["position_json"])
        self.assertNotIn("__CHART_ID:", dash["position_json"])
        self.assertNotIn("__DATASET_ID:", dash["json_metadata"])
        self.assertNotIn("__CHART_ID:", dash["json_metadata"])

    def test_provision_refreshes_datasets_and_sets_event_date_temporal(self):
        bootstrap = self._load_bootstrap()
        from gh_ecosystem import serving_spec
        fake_api = FakeSupersetAPI()
        bootstrap.provision(fake_api, serving_spec.build_bootstrap_spec())
        self.assertEqual(len(fake_api.refreshed_datasets), 8)
        for ds in fake_api.datasets.values():
            self.assertEqual(ds["main_dttm_col"], "event_date")
            event_date_col = next(c for c in ds["columns"] if c["column_name"] == "event_date")
            self.assertTrue(event_date_col["is_dttm"])

    def test_provision_fails_when_any_chart_returns_zero_rows(self):
        bootstrap = self._load_bootstrap()
        from gh_ecosystem import serving_spec
        fake_api = FakeSupersetAPI(empty_chart_name="Repository growth & fast-growth ranking")
        with self.assertRaisesRegex(RuntimeError, "Repository growth & fast-growth ranking"):
            bootstrap.provision(fake_api, serving_spec.build_bootstrap_spec())


if __name__ == "__main__":
    unittest.main()
