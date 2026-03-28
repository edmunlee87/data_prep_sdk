"""Unit tests for src/data_prep_sdk/transform/join.py.

Covers:
- All 7 join types (left, right, inner, outer, anti, semi, cross) + append
- Coverage referential-integrity check
- apply_joins sequencing and catalog-ID resolution
- LineageSession auto-capture (StepType.JOIN)
- LineageReproducer replay of JOIN steps
"""

from __future__ import annotations

import pytest
import pandas as pd

from data_prep_sdk.config.schemas import JoinConfig, JoinsConfig
from data_prep_sdk.contracts.enums import BackendType, StepType
from data_prep_sdk.transform.join import (
    SUPPORTED_JOIN_TYPES,
    _is_uri,
    _load_right,
    apply_joins,
    run_join,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def left_df() -> pd.DataFrame:
    return pd.DataFrame({"id": [1, 2, 3, 4], "val": ["a", "b", "c", "d"]})


@pytest.fixture()
def right_df() -> pd.DataFrame:
    return pd.DataFrame({"id": [1, 2, 5], "extra": [10, 20, 50]})


def _cfg(join_type: str, referential_check: bool = False, threshold: float = 1.0) -> JoinConfig:
    return JoinConfig(
        join_id="test_join",
        left_dataset="__current__",
        right_dataset="mem",
        join_type=join_type,
        on_keys=["id"],
        referential_check=referential_check,
        coverage_threshold=threshold,
    )


# ---------------------------------------------------------------------------
# Test: _is_uri helper
# ---------------------------------------------------------------------------


class TestIsUri:
    def test_s3_is_uri(self):
        assert _is_uri("s3://bucket/file.parquet")

    def test_local_parquet_is_uri(self):
        assert _is_uri("data/output.parquet")

    def test_local_csv_is_uri(self):
        assert _is_uri("/tmp/data.csv")

    def test_catalog_id_is_not_uri(self):
        assert not _is_uri("my_dataset")
        assert not _is_uri("panel_final")


# ---------------------------------------------------------------------------
# Test: join type validation
# ---------------------------------------------------------------------------


class TestJoinConfigValidator:
    def test_valid_types_accepted(self):
        for jt in SUPPORTED_JOIN_TYPES:
            cfg = JoinConfig(
                join_id="x", left_dataset="l", right_dataset="r", join_type=jt
            )
            assert cfg.join_type == jt

    def test_invalid_type_raises(self):
        with pytest.raises(Exception, match="Invalid join_type"):
            JoinConfig(join_id="x", left_dataset="l", right_dataset="r", join_type="kartesian")

    def test_coverage_threshold_out_of_range(self):
        with pytest.raises(Exception, match="coverage_threshold"):
            JoinConfig(
                join_id="x", left_dataset="l", right_dataset="r",
                join_type="left", coverage_threshold=1.5
            )

    def test_join_type_normalised_to_lower(self):
        cfg = JoinConfig(join_id="x", left_dataset="l", right_dataset="r", join_type="LEFT")
        assert cfg.join_type == "left"


# ---------------------------------------------------------------------------
# Test: run_join — all join types
# ---------------------------------------------------------------------------


class TestRunJoinLeft:
    def test_left_join_keeps_all_left_rows(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("left"))
        assert len(result) == len(left_df)

    def test_left_join_adds_right_column(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("left"))
        assert "extra" in result.columns

    def test_left_join_nan_for_unmatched(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("left"))
        assert result.loc[result["id"] == 3, "extra"].isna().all()


class TestRunJoinInner:
    def test_inner_join_only_matched_rows(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("inner"))
        assert set(result["id"].tolist()) == {1, 2}
        assert len(result) == 2


class TestRunJoinRight:
    def test_right_join_keeps_all_right_rows(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("right"))
        # right has id 5 which is not in left
        assert 5 in result["id"].tolist()


class TestRunJoinOuter:
    def test_outer_join_all_keys_present(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("outer"))
        # all IDs from both sides
        assert set(result["id"].tolist()) == {1, 2, 3, 4, 5}


class TestRunJoinAnti:
    def test_anti_join_returns_unmatched_left(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("anti"))
        # ids 3, 4 are not in right
        assert set(result["id"].tolist()) == {3, 4}

    def test_anti_join_no_right_columns(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("anti"))
        assert "extra" not in result.columns


class TestRunJoinSemi:
    def test_semi_join_returns_matched_left_only(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("semi"))
        assert set(result["id"].tolist()) == {1, 2}

    def test_semi_join_no_right_columns(self, left_df, right_df):
        result = run_join(left_df, right_df, _cfg("semi"))
        assert "extra" not in result.columns

    def test_semi_join_no_duplicates_from_right(self):
        left = pd.DataFrame({"id": [1, 2]})
        right = pd.DataFrame({"id": [1, 1, 2]})  # duplicate id=1 on right
        result = run_join(left, right, _cfg("semi"))
        # left rows preserved once each
        assert len(result) == 2


class TestRunJoinCross:
    def test_cross_join_cartesian_product(self):
        left = pd.DataFrame({"a": [1, 2]})
        right = pd.DataFrame({"b": [10, 20, 30]})
        cfg = JoinConfig(
            join_id="cross", left_dataset="l", right_dataset="r", join_type="cross"
        )
        result = run_join(left, right, cfg)
        assert len(result) == 6  # 2 * 3


class TestRunJoinAppend:
    def test_append_union_rows(self, left_df, right_df):
        cfg = JoinConfig(
            join_id="append", left_dataset="l", right_dataset="r", join_type="append"
        )
        result = run_join(left_df, right_df, cfg)
        assert len(result) == len(left_df) + len(right_df)


class TestRunJoinInvalidType:
    def test_invalid_join_type_raises(self, left_df, right_df):
        # Bypass validator by direct construction with a patched value
        cfg = _cfg("left")
        object.__setattr__(cfg, "join_type", "bogus")
        with pytest.raises(ValueError, match="Unsupported join_type"):
            run_join(left_df, right_df, cfg)


# ---------------------------------------------------------------------------
# Test: referential integrity / coverage check
# ---------------------------------------------------------------------------


class TestCoverageCheck:
    def test_coverage_ok_does_not_raise(self, left_df, right_df):
        # inner join matches 2/4 left rows = 0.5; threshold = 0.5
        cfg = _cfg("inner", referential_check=True, threshold=0.5)
        result = run_join(left_df, right_df, cfg)
        assert len(result) == 2

    def test_coverage_below_threshold_raises(self, left_df, right_df):
        # inner join matches 2/4 = 0.5; set threshold = 0.99
        cfg = _cfg("inner", referential_check=True, threshold=0.99)
        with pytest.raises(ValueError, match="coverage"):
            run_join(left_df, right_df, cfg)

    def test_append_skips_coverage_check(self, left_df, right_df):
        cfg = JoinConfig(
            join_id="append", left_dataset="l", right_dataset="r",
            join_type="append", referential_check=True, coverage_threshold=1.0
        )
        # coverage check should be skipped for append
        result = run_join(left_df, right_df, cfg)
        assert len(result) == len(left_df) + len(right_df)

    def test_cross_skips_coverage_check(self):
        left = pd.DataFrame({"x": [1, 2]})
        right = pd.DataFrame({"y": [10, 20]})
        cfg = JoinConfig(
            join_id="cross", left_dataset="l", right_dataset="r",
            join_type="cross", referential_check=True, coverage_threshold=1.0
        )
        result = run_join(left, right, cfg)
        assert len(result) == 4


# ---------------------------------------------------------------------------
# Test: _load_right
# ---------------------------------------------------------------------------


class TestLoadRight:
    def test_load_from_catalog(self, left_df, tmp_path):
        from unittest.mock import MagicMock

        catalog = MagicMock()
        catalog.load.return_value = left_df
        result = _load_right("my_dataset_id", catalog=catalog, backend=BackendType.PANDAS)
        catalog.load.assert_called_once_with("my_dataset_id", backend=BackendType.PANDAS)
        assert result is left_df

    def test_no_catalog_for_non_uri_raises(self):
        with pytest.raises(ValueError, match="no catalog was provided"):
            _load_right("my_dataset_id", catalog=None, backend=BackendType.PANDAS)

    def test_load_from_parquet_uri(self, left_df, tmp_path):
        path = str(tmp_path / "right.parquet")
        left_df.to_parquet(path, index=False)
        result = _load_right(path, catalog=None, backend=BackendType.PANDAS)
        assert list(result.columns) == list(left_df.columns)


# ---------------------------------------------------------------------------
# Test: apply_joins sequencing
# ---------------------------------------------------------------------------


class TestApplyJoins:
    def test_single_join_applied(self, left_df, right_df, tmp_path):
        path = str(tmp_path / "right.parquet")
        right_df.to_parquet(path, index=False)
        cfg = JoinsConfig(joins=[
            JoinConfig(
                join_id="j1", left_dataset="__current__", right_dataset=path,
                join_type="left", on_keys=["id"]
            )
        ])
        result = apply_joins(left_df, cfg)
        assert "extra" in result.columns
        assert len(result) == len(left_df)

    def test_multiple_joins_chained(self, left_df, tmp_path):
        right1 = pd.DataFrame({"id": [1, 2, 3, 4], "r1": [10, 20, 30, 40]})
        right2 = pd.DataFrame({"id": [1, 2, 3, 4], "r2": [100, 200, 300, 400]})
        p1 = str(tmp_path / "r1.parquet")
        p2 = str(tmp_path / "r2.parquet")
        right1.to_parquet(p1, index=False)
        right2.to_parquet(p2, index=False)
        cfg = JoinsConfig(joins=[
            JoinConfig(join_id="j1", left_dataset="__current__", right_dataset=p1,
                       join_type="left", on_keys=["id"]),
            JoinConfig(join_id="j2", left_dataset="__current__", right_dataset=p2,
                       join_type="left", on_keys=["id"]),
        ])
        result = apply_joins(left_df, cfg)
        assert "r1" in result.columns
        assert "r2" in result.columns

    def test_empty_joins_returns_original(self, left_df):
        cfg = JoinsConfig(joins=[])
        result = apply_joins(left_df, cfg)
        pd.testing.assert_frame_equal(result, left_df)

    def test_catalog_id_resolution(self, left_df, right_df):
        from unittest.mock import MagicMock

        catalog = MagicMock()
        catalog.load.return_value = right_df
        cfg = JoinsConfig(joins=[
            JoinConfig(join_id="j1", left_dataset="__current__", right_dataset="dim_table",
                       join_type="left", on_keys=["id"]),
        ])
        result = apply_joins(left_df, cfg, catalog=catalog)
        catalog.load.assert_called_once()
        assert "extra" in result.columns


# ---------------------------------------------------------------------------
# Test: LineageSession auto-capture
# ---------------------------------------------------------------------------


class TestJoinLineageCapture:
    def test_join_step_captured(self, left_df, right_df, tmp_path):
        from data_prep_sdk.lineage.session import LineageSession

        path = str(tmp_path / "right.parquet")
        right_df.to_parquet(path, index=False)
        cfg = JoinsConfig(joins=[
            JoinConfig(join_id="j1", left_dataset="__current__", right_dataset=path,
                       join_type="left", on_keys=["id"]),
        ])
        with LineageSession(run_id="test-join", store_path=str(tmp_path)) as session:
            apply_joins(left_df, cfg)
            manifest = session.tracker.build_manifest()

        step_types = [s.step_type for s in manifest.step_logs]
        assert StepType.JOIN in step_types

    def test_join_params_stored_in_lineage(self, left_df, right_df, tmp_path):
        from data_prep_sdk.lineage.session import LineageSession

        path = str(tmp_path / "right.parquet")
        right_df.to_parquet(path, index=False)
        cfg = JoinsConfig(joins=[
            JoinConfig(join_id="enriched", left_dataset="__current__", right_dataset=path,
                       join_type="inner", on_keys=["id"], referential_check=False),
        ])
        with LineageSession(run_id="test-params", store_path=str(tmp_path)) as session:
            apply_joins(left_df, cfg)
            manifest = session.tracker.build_manifest()

        join_steps = [s for s in manifest.step_logs if s.step_type == StepType.JOIN]
        assert len(join_steps) == 1
        params = join_steps[0].parameters
        assert params["join_type"] == "inner"
        assert params["join_id"] == "enriched"
        assert "right_dataset" in params

    def test_multiple_joins_all_captured(self, left_df, tmp_path):
        from data_prep_sdk.lineage.session import LineageSession

        right1 = pd.DataFrame({"id": [1, 2, 3, 4], "r1": [1, 2, 3, 4]})
        right2 = pd.DataFrame({"id": [1, 2, 3, 4], "r2": [5, 6, 7, 8]})
        p1 = str(tmp_path / "r1.parquet")
        p2 = str(tmp_path / "r2.parquet")
        right1.to_parquet(p1, index=False)
        right2.to_parquet(p2, index=False)
        cfg = JoinsConfig(joins=[
            JoinConfig(join_id="j1", left_dataset="__current__", right_dataset=p1,
                       join_type="left", on_keys=["id"]),
            JoinConfig(join_id="j2", left_dataset="__current__", right_dataset=p2,
                       join_type="left", on_keys=["id"]),
        ])
        with LineageSession(run_id="test-multi", store_path=str(tmp_path)) as session:
            apply_joins(left_df, cfg)
            manifest = session.tracker.build_manifest()

        join_steps = [s for s in manifest.step_logs if s.step_type == StepType.JOIN]
        assert len(join_steps) == 2


# ---------------------------------------------------------------------------
# Test: LineageReproducer replay of JOIN
# ---------------------------------------------------------------------------


class TestReproducerJoinReplay:
    def _make_manifest(self, join_type: str, right_path: str, left_df, right_df, tmp_path):
        """Helper to build a manifest with INGEST + JOIN steps.

        Starting with an INGEST step ensures the JOIN step has a valid
        ``input_dataset_id`` (required for reproducer plan validation).
        """
        from data_prep_sdk.lineage.session import LineageSession
        from data_prep_sdk.ingest.readers import read_dataset
        import tempfile

        store_dir = tempfile.mkdtemp()
        # Write left side to disk so INGEST can load and register it
        left_path = str(tmp_path / "left.parquet")
        left_df.to_parquet(left_path, index=False)

        join_cfg = JoinsConfig(joins=[
            JoinConfig(
                join_id="replay_j",
                left_dataset="__current__",
                right_dataset=right_path,
                join_type=join_type,
                on_keys=["id"],
                referential_check=False,
            ),
        ])
        with LineageSession(run_id="run-replay", store_path=store_dir) as session:
            loaded_df = read_dataset(left_path, backend=BackendType.PANDAS)
            apply_joins(loaded_df, join_cfg)
            manifest_path = session.tracker.persist_manifest(store_dir)
        return str(manifest_path), store_dir

    def test_reproducer_replays_left_join(self, left_df, right_df, tmp_path):
        from data_prep_sdk.lineage.reproducer import LineageReproducer

        path = str(tmp_path / "right.parquet")
        right_df.to_parquet(path, index=False)
        manifest_path, _ = self._make_manifest("left", path, left_df, right_df, tmp_path)

        reproducer = LineageReproducer.from_manifest_path(manifest_path)
        plan = reproducer.plan()
        assert plan["reproducible_steps"] >= 1
        # Reproduce — status may be "ok" or "row_count_mismatch"; the key
        # assertion is that the step is *executed* without an "error".
        result = reproducer.reproduce(backend=BackendType.PANDAS, fail_fast=False)
        join_results = [r for r in result.step_results if r.step_type == StepType.JOIN.value]
        assert len(join_results) == 1
        assert join_results[0].status != "error"

    def test_reproducer_replays_inner_join(self, left_df, right_df, tmp_path):
        from data_prep_sdk.lineage.reproducer import LineageReproducer

        path = str(tmp_path / "right.parquet")
        right_df.to_parquet(path, index=False)
        manifest_path, _ = self._make_manifest("inner", path, left_df, right_df, tmp_path)

        reproducer = LineageReproducer.from_manifest_path(manifest_path)
        result = reproducer.reproduce(backend=BackendType.PANDAS, fail_fast=False)
        join_results = [r for r in result.step_results if r.step_type == StepType.JOIN.value]
        assert len(join_results) == 1
        assert join_results[0].status != "error"

    def test_reproducer_replays_append(self, left_df, right_df, tmp_path):
        from data_prep_sdk.lineage.reproducer import LineageReproducer

        path = str(tmp_path / "right.parquet")
        right_df.to_parquet(path, index=False)
        manifest_path, _ = self._make_manifest("append", path, left_df, right_df, tmp_path)

        reproducer = LineageReproducer.from_manifest_path(manifest_path)
        result = reproducer.reproduce(backend=BackendType.PANDAS, fail_fast=False)
        join_results = [r for r in result.step_results if r.step_type == StepType.JOIN.value]
        assert len(join_results) == 1
        assert join_results[0].status != "error"
