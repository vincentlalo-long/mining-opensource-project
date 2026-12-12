"""Experiment harness validation, append-only persistence and CLI checks."""

import errno
import io
import json
import multiprocessing
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from decimal import Decimal
from pathlib import Path
from unittest import mock

from gh_ecosystem.ingest import EXPERIMENT_COLUMNS, read_csv, write_csv
from gh_ecosystem.status import check_results_header

from gh_ecosystem.experiments import (
    EXPERIMENTS,
    WINDOWS_LOCK_RETRY_SECONDS,
    ExperimentResult,
    ExperimentSpec,
    Measurement,
    _lock_file_path,
    _retry_nonblocking_lock,
    append_experiment_rows,
    build_rows,
    main,
    record_measurements,
    resolve_experiments_path,
    run_experiment,
    validate_experiment_id,
    validate_numeric_value,
)


ROOT = Path(__file__).resolve().parents[1]


def _write_config(directory, experiments_path):
    config_dir = Path(directory) / "cfg"
    config_dir.mkdir(parents=True, exist_ok=True)
    config_path = config_dir / "config.json"
    config_path.write_text(
        json.dumps({"inspection": {"experiments_path": str(experiments_path)}}),
        encoding="utf-8",
    )
    return config_path


class ValidationTests(unittest.TestCase):
    def test_validate_numeric_value_accepts_int_float_decimal_and_rejects_invalid(self):
        for value in (0, 42, -3, 0.0, 3.14, Decimal("12.5")):
            self.assertEqual(validate_numeric_value(value, metric="m"), value)

        for value in (
            None,
            True,
            False,
            "",
            "42",
            "3.14",
            float("nan"),
            float("inf"),
            float("-inf"),
            Decimal("NaN"),
            Decimal("Infinity"),
            [1],
            {},
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    validate_numeric_value(value, metric="m")

    def test_validate_experiment_id_and_text_fields(self):
        for experiment_id in ("EXP-002", "ISSUE-20", "S4_FMT.1"):
            self.assertEqual(validate_experiment_id(experiment_id), experiment_id)

        for experiment_id in ("", "  ", "EXP 002", "../EXP", "EXP\n002", None):
            with self.subTest(experiment_id=experiment_id):
                with self.assertRaises(ValueError):
                    validate_experiment_id(experiment_id)

    def test_build_rows_validates_all_fields_and_supports_row_level_source_override(self):
        for measurements in (
            (Measurement("a", 1, "count"), Measurement("b", 2.5, "seconds")),
            [Measurement("a", 1, "count"), Measurement("b", 2.5, "seconds")],
        ):
            rows = build_rows(
                "EXP-002",
                run_id="run-1",
                recorded_at="2026-12-06T00:00:00Z",
                config_label="config/dev.yml",
                source_file="default:file",
                measurements=measurements,
            )
            self.assertEqual([list(row) for row in rows], [EXPERIMENT_COLUMNS, EXPERIMENT_COLUMNS])
            self.assertEqual([row["source_file"] for row in rows], ["default:file", "default:file"])

        override = build_rows(
            "EXP-002",
            run_id="run-1",
            recorded_at="2026-12-06T00:00:00Z",
            config_label="config/dev.yml",
            source_file="default:file",
            measurements=(Measurement("a", 1, "count", source_file="row:file"),),
        )
        self.assertEqual(override[0]["source_file"], "row:file")

        with self.assertRaises(ValueError):
            build_rows(
                "EXP-002",
                run_id="run-1",
                recorded_at="2026-12-06T00:00:00Z",
                config_label="config/dev.yml",
                source_file="default:file",
                measurements=(),
            )
        with self.assertRaises(ValueError):
            build_rows(
                "EXP-002",
                run_id="run-1",
                recorded_at="2026-12-06T00:00:00Z",
                config_label="config/dev.yml",
                source_file="default:file",
                measurements="abc",
            )

        invalid_measurements = (
            Measurement("a", 1, " "),
            Measurement("a\nb", 1, "count"),
            Measurement("a", 1, "count", source_file="bad\nfile"),
            Measurement("", 1, "count"),
            Measurement("a", "not-a-number", "count"),
            Measurement("a", 1, ""),
        )
        for measurement in invalid_measurements:
            with self.subTest(measurement=measurement):
                with self.assertRaises(ValueError):
                    build_rows(
                        "EXP-002",
                        run_id="run-1",
                        recorded_at="2026-12-06T00:00:00Z",
                        config_label="config/dev.yml",
                        source_file="default:file",
                        measurements=(measurement,),
                    )

        with self.assertRaises(ValueError):
            build_rows(
                "EXP-002",
                run_id="run-1",
                recorded_at="not-a-timestamp",
                config_label="config/dev.yml",
                source_file="default:file",
                measurements=(Measurement("a", 1, "count"),),
            )

    def test_build_rows_requires_utc_recorded_at(self):
        for recorded_at in ("2026-12-06T00:00:00", "2026-12-06", "2026-12-06T00:00:00+05:00"):
            with self.subTest(recorded_at=recorded_at):
                with self.assertRaises(ValueError):
                    build_rows(
                        "EXP-002",
                        run_id="run-1",
                        recorded_at=recorded_at,
                        config_label="config/dev.yml",
                        source_file="default:file",
                        measurements=(Measurement("a", 1, "count"),),
                    )

        for recorded_at in ("2026-12-06T00:00:00Z", "2026-12-06T00:00:00+00:00"):
            rows = build_rows(
                "EXP-002",
                run_id="run-1",
                recorded_at=recorded_at,
                config_label="config/dev.yml",
                source_file="default:file",
                measurements=(Measurement("a", 1, "count"),),
            )
            self.assertEqual(rows[0]["recorded_at"], recorded_at)

    def test_resolve_experiments_path_supports_local_cluster_and_absolute_paths(self):
        self.assertEqual(
            resolve_experiments_path({"inspection": {"experiments_path": "results/experiments.csv"}}),
            ROOT / "results/experiments.csv",
        )
        self.assertEqual(
            resolve_experiments_path({"inspection": {"experiments_path": "/workspace/results/experiments.csv"}}),
            ROOT / "results/experiments.csv",
        )
        self.assertEqual(
            resolve_experiments_path({"inspection": {"experiments_path": str(Path(tempfile.gettempdir()) / "custom/experiments.csv")}}),
            Path(tempfile.gettempdir()) / "custom/experiments.csv",
        )

        from gh_ecosystem.ingest import load_config

        for name in ("config/dev.yml", "config/contract-cluster.example.yml"):
            config = load_config(ROOT / name)
            self.assertEqual(resolve_experiments_path(config), ROOT / "results/experiments.csv")

        for config in ({}, {"inspection": {}}, {"inspection": {"experiments_path": "  "}}):
            with self.subTest(config=config):
                with self.assertRaises(ValueError):
                    resolve_experiments_path(config)


def _rows(experiment_id="EXP-002", source_file="harness:test", value=1):
    return build_rows(
        experiment_id,
        run_id="seed-run",
        recorded_at="2026-12-06T00:00:00Z",
        config_label="config/dev.yml",
        source_file=source_file,
        measurements=(Measurement("seed.metric", value, "count"),),
    )


def _append_worker(payload):
    csv_path, run_id, count = payload
    rows = build_rows(
        "EXP-002",
        run_id=run_id,
        recorded_at="2026-12-06T00:00:00Z",
        config_label="config/dev.yml",
        source_file="harness:test",
        measurements=(Measurement("concurrent.metric", 1, "count"),),
    )
    for _ in range(count):
        append_experiment_rows(Path(csv_path), rows)


class AppendTests(unittest.TestCase):
    def test_append_creates_header_on_new_file_and_passes_status_check(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "nested" / "experiments.csv"
            rows = _rows()
            append_experiment_rows(csv_path, rows)
            self.assertTrue(csv_path.exists())
            written = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(written), 1)
            self.assertEqual(written[0]["metric"], "seed.metric")
            self.assertEqual(written[0]["value"], "1")
            self.assertIsNone(check_results_header(csv_path))

    def test_append_preserves_existing_bytes_verbatim_and_creates_no_sibling_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)
            config = json.loads(config_path.read_text(encoding="utf-8"))
            write_csv(csv_path, EXPERIMENT_COLUMNS, _rows(experiment_id="S0-SCHEMA-001"))
            before_bytes = csv_path.read_bytes()

            outcomes = []
            for _ in range(2):
                outcomes.append(record_measurements(
                    "EXP-002",
                    config,
                    config_path,
                    ExperimentResult(source_file="harness:test", measurements=(Measurement("m", 1, "count"),)),
                ))

            after_bytes = csv_path.read_bytes()
            self.assertTrue(after_bytes.startswith(before_bytes))
            self.assertNotEqual(outcomes[0]["run_id"], outcomes[1]["run_id"])

            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), 3)
            for run_id in (outcomes[0]["run_id"], outcomes[1]["run_id"]):
                run_rows = [row for row in rows if row["run_id"] == run_id]
                self.assertEqual(len(run_rows), 1)
                self.assertEqual({row["recorded_at"] for row in run_rows}, {run_rows[0]["recorded_at"]})

            self.assertEqual([path.name for path in csv_path.parent.iterdir()], [csv_path.name])

    def test_append_handles_existing_file_without_trailing_newline(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "experiments.csv"
            write_csv(csv_path, EXPERIMENT_COLUMNS, _rows())
            csv_path.write_bytes(csv_path.read_bytes().rstrip(b"\n"))
            self.assertFalse(csv_path.read_bytes().endswith(b"\n"))

            append_experiment_rows(csv_path, _rows())
            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[1]["metric"], "seed.metric")

    def test_append_rejects_bad_header_and_zero_byte_file_without_modifying_file(self):
        with tempfile.TemporaryDirectory() as directory:
            for payload in (b"wrong,header\n1,2\n", b""):
                with self.subTest(payload=payload):
                    csv_path = Path(directory) / "experiments.csv"
                    csv_path.write_bytes(payload)
                    before_bytes = csv_path.read_bytes()
                    with self.assertRaises(ValueError):
                        append_experiment_rows(csv_path, _rows())
                    self.assertEqual(csv_path.read_bytes(), before_bytes)

    def test_lock_file_lives_in_tempdir_and_not_beside_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            lock_path = _lock_file_path(csv_path)
            self.assertEqual(lock_path.parent, Path(tempfile.gettempdir()))
            self.assertTrue(lock_path.name.startswith("gh-ecosystem-experiments-"))
            self.assertTrue(lock_path.name.endswith(".lock"))
            self.assertNotEqual(lock_path.parent, csv_path.parent)

    @unittest.skipIf(os.name == "nt", "fork-based concurrency test")
    def test_concurrent_processes_append_without_loss_or_interleaving(self):
        context = multiprocessing.get_context("fork")
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            csv_path.parent.mkdir(parents=True)
            workers, per_worker = 8, 5
            processes = [
                context.Process(target=_append_worker, args=((str(csv_path), f"run-{index}", per_worker),))
                for index in range(workers)
            ]
            for process in processes:
                process.start()
            for process in processes:
                process.join(timeout=60)
            for process in processes:
                if process.is_alive():
                    process.terminate()
                    process.join()
                self.assertEqual(process.exitcode, 0)

            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), workers * per_worker)
            self.assertEqual({row["run_id"] for row in rows}, {f"run-{index}" for index in range(workers)})
            self.assertEqual({row["metric"] for row in rows}, {"concurrent.metric"})
            self.assertIsNone(check_results_header(csv_path))

    def test_append_does_not_reload_full_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "experiments.csv"
            write_csv(csv_path, EXPERIMENT_COLUMNS, _rows())
            with mock.patch("gh_ecosystem.experiments.read_csv", side_effect=AssertionError("full read"), create=True):
                append_experiment_rows(csv_path, _rows())
            self.assertEqual(len(read_csv(csv_path, EXPERIMENT_COLUMNS)), 2)

    def test_record_measurements_validation_failure_writes_zero_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "experiments.csv"
            config_path = _write_config(directory, csv_path)
            config = json.loads(config_path.read_text(encoding="utf-8"))
            write_csv(csv_path, EXPERIMENT_COLUMNS, _rows())
            before_bytes = csv_path.read_bytes()

            for bad_value in (float("nan"), "not-a-number"):
                with self.subTest(bad_value=bad_value):
                    result = ExperimentResult(
                        source_file="harness:test",
                        measurements=(
                            Measurement("valid.one", 1, "count"),
                            Measurement("valid.two", 2, "count"),
                            Measurement("invalid", bad_value, "count"),
                        ),
                    )
                    with self.assertRaises(ValueError):
                        record_measurements("EXP-002", config, config_path, result)
                    self.assertEqual(csv_path.read_bytes(), before_bytes)


class RunExperimentTests(unittest.TestCase):
    def test_run_experiment_with_fake_experiment_appends_and_reruns_with_new_run_id(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)

            def fake_runner(config, resolved_config_path):
                return ExperimentResult(
                    source_file="harness:fake",
                    measurements=(
                        Measurement("fake.count", 7, "count"),
                        Measurement("fake.seconds", 0.5, "seconds"),
                    ),
                )

            registry = {"EXP-FAKE": ExperimentSpec("EXP-FAKE", "fake", fake_runner)}
            first = run_experiment("EXP-FAKE", config_path, registry=registry)
            second = run_experiment("EXP-FAKE", config_path, registry=registry)

            self.assertNotEqual(first["run_id"], second["run_id"])
            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), 4)
            self.assertEqual({row["config"] for row in rows}, {config_path.as_posix()})
            self.assertEqual([row["metric"] for row in rows], ["fake.count", "fake.seconds"] * 2)
            self.assertEqual([row["value"] for row in rows], ["7", "0.5"] * 2)
            self.assertEqual([row["unit"] for row in rows], ["count", "seconds"] * 2)
            self.assertIsNone(check_results_header(csv_path))

    def test_run_experiment_fails_before_invoking_handler_on_bad_csv_header(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            csv_path.parent.mkdir(parents=True)
            csv_path.write_bytes(b"wrong,header\n1,2\n")
            config_path = _write_config(directory, csv_path)
            called = []

            def spy_runner(config, resolved_config_path):
                called.append(True)
                return ExperimentResult(source_file="harness:spy", measurements=(Measurement("m", 1, "count"),))

            registry = {"EXP-FAKE": ExperimentSpec("EXP-FAKE", "spy", spy_runner)}
            with self.assertRaises(ValueError):
                run_experiment("EXP-FAKE", config_path, registry=registry)
            self.assertEqual(called, [])

    def test_run_experiment_rejects_unknown_id(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)
            with self.assertRaises(ValueError) as raised:
                run_experiment("EXP-999", config_path)
            self.assertIn("EXP-001", str(raised.exception))
            self.assertIn("EXP-002", str(raised.exception))
            self.assertFalse(csv_path.exists())

    def test_real_noop_experiment_exp_002_via_cli_and_rerun(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)

            with redirect_stdout(io.StringIO()):
                first_code = main(["--id", "EXP-002", "--config", str(config_path)])
            first_bytes = csv_path.read_bytes()
            with redirect_stdout(io.StringIO()):
                second_code = main(["--id", "EXP-002", "--config", str(config_path)])
            second_bytes = csv_path.read_bytes()

            self.assertEqual((first_code, second_code), (0, 0))
            self.assertTrue(second_bytes.startswith(first_bytes))

            rows = read_csv(csv_path, EXPERIMENT_COLUMNS)
            self.assertEqual(len(rows), 4)
            self.assertEqual([row["metric"] for row in rows],
                             ["noop.wall_seconds", "noop.status"] * 2)
            for row in rows:
                if row["metric"] == "noop.wall_seconds":
                    self.assertEqual(row["unit"], "seconds")
                    self.assertGreaterEqual(float(row["value"]), 0.0)
                else:
                    self.assertEqual(row["unit"], "boolean")
                    self.assertEqual(row["value"], "1")
                self.assertTrue(row["recorded_at"].endswith("Z"))
                self.assertEqual(row["source_file"], "harness:noop")
            self.assertEqual(len({row["run_id"] for row in rows}), 2)
            self.assertIsNone(check_results_header(csv_path))

    def test_run_experiment_rejects_malformed_registry_entry(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)
            with self.assertRaises(ValueError) as raised:
                run_experiment("EXP-BAD", config_path, registry={"EXP-BAD": object()})
            self.assertIn("ExperimentSpec", str(raised.exception))
            self.assertFalse(csv_path.exists())

    def test_cli_returns_nonzero_on_unknown_id(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                code = main(["--id", "EXP-999", "--config", str(config_path)])
            self.assertEqual(code, 1)
            self.assertIn("EXP-999", stderr.getvalue())
            self.assertFalse(csv_path.exists())

    def test_cli_returns_nonzero_on_invalid_metric(self):
        with tempfile.TemporaryDirectory() as directory:
            csv_path = Path(directory) / "data" / "experiments.csv"
            config_path = _write_config(directory, csv_path)

            def bad_runner(config, resolved_config_path):
                return ExperimentResult(
                    source_file="harness:bad",
                    measurements=(Measurement("bad.metric", float("nan"), "count"),),
                )

            registry = {"EXP-BAD": ExperimentSpec("EXP-BAD", "bad", bad_runner)}
            stderr = io.StringIO()
            with mock.patch.dict(EXPERIMENTS, registry, clear=True):
                with redirect_stderr(stderr):
                    code = main(["--id", "EXP-BAD", "--config", str(config_path)])
            self.assertEqual(code, 1)
            self.assertIn("make exp:", stderr.getvalue())
            self.assertFalse(csv_path.exists())


class WindowsLockTests(unittest.TestCase):
    def test_retries_with_short_sleep_on_eacces_and_edeadlk(self):
        calls = []
        pending = [OSError(errno.EACCES, "busy"), OSError(errno.EDEADLK, "deadlock")]

        def locking(fd, mode, size):
            calls.append((fd, mode, size))
            if pending:
                raise pending.pop(0)

        sleeps = []
        _retry_nonblocking_lock(locking, 3, mode=2, sleep=sleeps.append)

        self.assertEqual(calls, [(3, 2, 1)] * 3)
        self.assertEqual(sleeps, [WINDOWS_LOCK_RETRY_SECONDS] * 2)
        self.assertLessEqual(WINDOWS_LOCK_RETRY_SECONDS, 0.02)

    def test_reraises_unexpected_oserror(self):
        def locking(fd, mode, size):
            raise OSError(errno.EINVAL, "bad mode")

        with self.assertRaises(OSError):
            _retry_nonblocking_lock(locking, 0, mode=2, sleep=lambda _: None)

    def test_gives_up_after_max_attempts(self):
        calls = []

        def locking(fd, mode, size):
            calls.append((fd, mode, size))
            raise OSError(errno.EACCES, "busy")

        with self.assertRaises(OSError):
            _retry_nonblocking_lock(locking, 0, mode=2, sleep=lambda _: None, max_attempts=3)
        self.assertEqual(len(calls), 3)


if __name__ == "__main__":
    unittest.main()
