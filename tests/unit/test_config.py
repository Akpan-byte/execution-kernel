# CHANGE_SUMMARY
# 2026-08-09  kilo
#   - Added unit tests for ``execution_kernel.config.KernelConfig``.
#   - Covers default values, dictionary/file round-trips, numeric coercion,
#     validation failures, atomic writes, and derived directory helpers.
# WHY: Config is Phase 0 foundation; every field and code path must be guarded
#      before journal/audit/reconciler modules depend on it.

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from execution_kernel.config import ConfigValidationError, KernelConfig


class TestKernelConfigDefaults:
    def test_defaults(self, tmp_path: Path) -> None:
        cfg = KernelConfig(data_dir=tmp_path)

        assert cfg.data_dir == tmp_path
        assert cfg.journal_max_size == 100_000_000
        assert cfg.snapshot_interval_seconds == 60.0
        assert cfg.audit_max_size == 100_000_000
        assert cfg.default_max_retries == 3
        assert cfg.default_backoff_base == 1.0
        assert cfg.stale_quote_seconds == 5.0
        assert cfg.reconciler_interval_seconds == 5.0
        assert cfg.position_suspect_window_seconds == 60.0

    def test_derived_directories(self, tmp_path: Path) -> None:
        cfg = KernelConfig(data_dir=tmp_path)

        assert cfg.journal_dir() == tmp_path / "journal"
        assert cfg.snapshot_dir() == tmp_path / "snapshots"
        assert cfg.audit_dir() == tmp_path / "audit"


class TestKernelConfigFromDict:
    def test_full_dict(self, tmp_path: Path) -> None:
        raw = {
            "data_dir": str(tmp_path),
            "journal_max_size": 50_000_000,
            "snapshot_interval_seconds": 30.0,
            "audit_max_size": 25_000_000,
            "default_max_retries": 5,
            "default_backoff_base": 2.0,
            "stale_quote_seconds": 3.0,
            "reconciler_interval_seconds": 10.0,
            "position_suspect_window_seconds": 45.0,
        }
        cfg = KernelConfig.from_dict(raw)

        assert cfg.data_dir == tmp_path
        assert cfg.journal_max_size == 50_000_000
        assert cfg.snapshot_interval_seconds == 30.0
        assert cfg.audit_max_size == 25_000_000
        assert cfg.default_max_retries == 5
        assert cfg.default_backoff_base == 2.0
        assert cfg.stale_quote_seconds == 3.0
        assert cfg.reconciler_interval_seconds == 10.0
        assert cfg.position_suspect_window_seconds == 45.0

    def test_partial_dict_uses_defaults(self, tmp_path: Path) -> None:
        cfg = KernelConfig.from_dict({"data_dir": str(tmp_path)})

        assert cfg.data_dir == tmp_path
        assert cfg.default_max_retries == 3
        assert cfg.position_suspect_window_seconds == 60.0

    def test_string_numeric_coercion(self, tmp_path: Path) -> None:
        cfg = KernelConfig.from_dict(
            {
                "data_dir": str(tmp_path),
                "journal_max_size": "1000",
                "snapshot_interval_seconds": "120",
                "default_backoff_base": "0.5",
            }
        )

        assert cfg.journal_max_size == 1000
        assert cfg.snapshot_interval_seconds == 120.0
        assert cfg.default_backoff_base == 0.5

    def test_unknown_keys_are_ignored(self, tmp_path: Path) -> None:
        cfg = KernelConfig.from_dict(
            {
                "data_dir": str(tmp_path),
                "future_feature": True,
            }
        )
        assert cfg.data_dir == tmp_path

    def test_missing_data_dir_raises(self) -> None:
        with pytest.raises(ConfigValidationError, match="data_dir is required"):
            KernelConfig.from_dict({})

    def test_non_dict_input_raises(self) -> None:
        with pytest.raises(ConfigValidationError, match="expected dict"):
            KernelConfig.from_dict("not a dict")  # type: ignore[arg-type]


class TestKernelConfigValidation:
    def test_empty_data_dir_string_raises(self) -> None:
        with pytest.raises(ConfigValidationError, match="data_dir is required"):
            KernelConfig.from_dict({"data_dir": ""})

    def test_whitespace_data_dir_string_raises(self) -> None:
        with pytest.raises(ConfigValidationError, match="data_dir is required"):
            KernelConfig.from_dict({"data_dir": "   "})

    def test_non_path_data_dir_raises(self) -> None:
        with pytest.raises(ConfigValidationError, match="data_dir must be a Path"):
            KernelConfig(data_dir="/tmp")  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "field,bad_value",
        [
            ("journal_max_size", 0),
            ("journal_max_size", -1),
            ("audit_max_size", 0),
            ("default_max_retries", 0),
            ("default_max_retries", -1),
        ],
    )
    def test_positive_int_fields_reject_invalid(
        self, tmp_path: Path, field: str, bad_value: int
    ) -> None:
        kwargs = {"data_dir": tmp_path, field: bad_value}
        with pytest.raises(ConfigValidationError, match=f"{field} must be positive"):
            KernelConfig(**kwargs)

    @pytest.mark.parametrize(
        "field,bad_value",
        [
            ("snapshot_interval_seconds", 0.0),
            ("snapshot_interval_seconds", -0.1),
            ("default_backoff_base", 0.0),
            ("stale_quote_seconds", 0.0),
            ("reconciler_interval_seconds", 0.0),
        ],
    )
    def test_positive_float_fields_reject_invalid(
        self, tmp_path: Path, field: str, bad_value: float
    ) -> None:
        kwargs = {"data_dir": tmp_path, field: bad_value}
        with pytest.raises(ConfigValidationError, match=f"{field} must be positive"):
            KernelConfig(**kwargs)

    def test_position_suspect_window_non_negative(self, tmp_path: Path) -> None:
        with pytest.raises(
            ConfigValidationError,
            match="position_suspect_window_seconds must be non-negative",
        ):
            KernelConfig(data_dir=tmp_path, position_suspect_window_seconds=-1.0)

    def test_zero_position_suspect_window_allowed(self, tmp_path: Path) -> None:
        cfg = KernelConfig(data_dir=tmp_path, position_suspect_window_seconds=0.0)
        assert cfg.position_suspect_window_seconds == 0.0

    def test_bool_values_rejected_as_numeric(self, tmp_path: Path) -> None:
        with pytest.raises(ConfigValidationError, match="journal_max_size must be an integer"):
            KernelConfig(data_dir=tmp_path, journal_max_size=True)  # type: ignore[arg-type]

        with pytest.raises(ConfigValidationError, match="stale_quote_seconds must be a number"):
            KernelConfig(data_dir=tmp_path, stale_quote_seconds=False)  # type: ignore[arg-type]

    def test_coerce_rejects_bad_string(self, tmp_path: Path) -> None:
        with pytest.raises(ConfigValidationError, match="journal_max_size must be an integer"):
            KernelConfig.from_dict(
                {"data_dir": str(tmp_path), "journal_max_size": "not-a-number"}
            )


class TestKernelConfigFileRoundTrip:
    def test_to_file_and_from_file(self, tmp_path: Path) -> None:
        config_path = tmp_path / "kernel.json"
        original = KernelConfig(
            data_dir=tmp_path / "data",
            journal_max_size=10_000,
            snapshot_interval_seconds=15.0,
            audit_max_size=5_000,
            default_max_retries=2,
            default_backoff_base=0.25,
            stale_quote_seconds=1.5,
            reconciler_interval_seconds=2.0,
            position_suspect_window_seconds=30.0,
        )

        original.to_file(config_path)
        restored = KernelConfig.from_file(config_path)

        assert restored == original

    def test_to_file_creates_parent_directories(self, tmp_path: Path) -> None:
        config_path = tmp_path / "nested" / "deep" / "kernel.json"
        cfg = KernelConfig(data_dir=tmp_path)

        cfg.to_file(config_path)

        assert config_path.exists()
        assert KernelConfig.from_file(config_path) == cfg

    def test_to_file_is_atomic(self, tmp_path: Path) -> None:
        config_path = tmp_path / "kernel.json"
        cfg = KernelConfig(data_dir=tmp_path)

        cfg.to_file(config_path)

        # No leftover temporary files should exist.
        leftover = list(tmp_path.glob("kernel.json.tmp-*"))
        assert leftover == []

        # The final file should contain valid JSON matching the config.
        parsed = json.loads(config_path.read_text(encoding="utf-8"))
        assert parsed["data_dir"] == str(tmp_path)

    def test_from_file_missing_file_raises(self, tmp_path: Path) -> None:
        missing = tmp_path / "does-not-exist.json"
        with pytest.raises(ConfigValidationError, match="cannot read config file"):
            KernelConfig.from_file(missing)

    def test_from_file_invalid_json_raises(self, tmp_path: Path) -> None:
        bad_file = tmp_path / "bad.json"
        bad_file.write_text("{not json", encoding="utf-8")
        with pytest.raises(ConfigValidationError, match="invalid JSON"):
            KernelConfig.from_file(bad_file)

    def test_from_file_non_object_raises(self, tmp_path: Path) -> None:
        bad_file = tmp_path / "bad.json"
        bad_file.write_text("[1, 2, 3]", encoding="utf-8")
        with pytest.raises(ConfigValidationError, match="must contain a JSON object"):
            KernelConfig.from_file(bad_file)


class TestKernelConfigSerialization:
    def test_to_dict_round_trip(self, tmp_path: Path) -> None:
        original = KernelConfig(
            data_dir=tmp_path / "data",
            default_max_retries=7,
        )
        serialized = original.to_dict()

        assert serialized["data_dir"] == str(tmp_path / "data")
        assert serialized["default_max_retries"] == 7

        restored = KernelConfig.from_dict(serialized)
        assert restored == original
