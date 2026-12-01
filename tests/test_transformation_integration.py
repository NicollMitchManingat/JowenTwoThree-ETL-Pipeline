from datetime import date
from pathlib import Path
from zoneinfo import ZoneInfo

from pipelines.config import load_config
from pipelines.extraction.batch import stage_extraction
from pipelines.transformation.run import main

BUSINESS_DATE = date(2026, 10, 16)


def _config(tmp_path: Path):
    return load_config(
        {
            "ETL_MOCK_MODE": "true",
            "ETL_STAGING_DIR": str(tmp_path / "bronze"),
            "ETL_LOG_DIR": str(tmp_path / "logs"),
            "ETL_HANDOVER_DIR": str(tmp_path / "handover"),
            "ETL_SILVER_DIR": str(tmp_path / "silver"),
            "ETL_QUARANTINE_DIR": str(tmp_path / "quarantine"),
            "ETL_TRANSFORM_LOG_DIR": str(tmp_path / "logs" / "transformation"),
            "ETL_LOOKBACK_DAYS": "1",
            "ETL_LOW_STOCK_THRESHOLD": "5",
        }
    )


def _set_env(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("ETL_MOCK_MODE", "true")
    monkeypatch.setenv("ETL_STAGING_DIR", str(tmp_path / "bronze"))
    monkeypatch.setenv("ETL_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("ETL_HANDOVER_DIR", str(tmp_path / "handover"))
    monkeypatch.setenv("ETL_SILVER_DIR", str(tmp_path / "silver"))
    monkeypatch.setenv("ETL_QUARANTINE_DIR", str(tmp_path / "quarantine"))
    monkeypatch.setenv(
        "ETL_TRANSFORM_LOG_DIR", str(tmp_path / "logs" / "transformation")
    )
    monkeypatch.setenv("ETL_LOOKBACK_DAYS", "1")
    monkeypatch.setenv("ETL_LOW_STOCK_THRESHOLD", "5")


def test_cli_demo_runs_transformation_end_to_end(tmp_path: Path, monkeypatch) -> None:
    config = _config(tmp_path)
    source = stage_extraction(BUSINESS_DATE, BUSINESS_DATE, config)
    _set_env(monkeypatch, tmp_path)

    code = main(["--manifest", str(source)])

    assert code == 0
    manifests = list((tmp_path / "silver").glob("Transform_*/manifest.json"))
    assert len(manifests) == 1
    assert (manifests[0].parent / "fact_sales_summary.parquet").exists()
    assert "APPROVED" in manifests[0].read_text()


def test_cli_dry_run_writes_no_transformation_output(
    tmp_path: Path, monkeypatch
) -> None:
    config = _config(tmp_path)
    source = stage_extraction(BUSINESS_DATE, BUSINESS_DATE, config)
    _set_env(monkeypatch, tmp_path)

    code = main(["--manifest", str(source), "--dry-run"])

    assert code == 0
    assert not (tmp_path / "silver").exists()
    assert not (tmp_path / "quarantine").exists()
    assert not (tmp_path / "logs" / "transformation").exists()
    assert not list((tmp_path / "handover").glob("Transform_*"))



def test_v2_packages_are_immutable_and_detect_changed_input(tmp_path):
    import pytest

    from pipelines.artifacts import read_package
    from pipelines.extraction.batch import stage_extraction
    from pipelines.transformation.batch import transform_batch

    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    first = stage_extraction(date(2026, 10, 15), date(2026, 10, 16), config)
    second = stage_extraction(date(2026, 10, 15), date(2026, 10, 16), config)
    assert first != second
    output = transform_batch(first, config)
    manifest, frames = read_package(output, "transformation")
    assert manifest["decision"] == "APPROVED"
    assert len(frames["fact_sales_summary"]) == 2
    assert len(frames["fact_traffic_summary"]) == 2
    snapshot = frames["fact_inventory_summary"].iloc[0]
    business_date = snapshot["snapshot_at"].astimezone(ZoneInfo(config.etl.timezone)).date()
    assert business_date.strftime("%Y%m%d") == str(snapshot["date_key"])
    raw_manifest, _ = read_package(first, "extraction")
    target = first.parent / raw_manifest["tables"]["transactions"]["path"]
    original = target.read_bytes()
    target.write_bytes(original + b"changed")
    with pytest.raises(ValueError, match="checksum"):
        transform_batch(first, config)
    read_package(second, "extraction")  # The other run remains intact.


def test_v2_stage2_holds_financial_rejections(tmp_path):
    from pipelines.artifacts import read_package, write_package
    from pipelines.extraction.batch import extract_batch
    from pipelines.transformation.batch import transform_batch
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    raw, capture = extract_batch(date(2026, 10, 16), date(2026, 10, 16), config)
    raw["transactions"]["total"] = raw["transactions"]["total"].astype(str)
    raw["transactions"].loc[0, "total"] = "invalid"
    source = write_package(config.etl.staging_dir, "Run_bad_money", "extraction", raw,
                           {"dates": ["2026-10-16"], "snapshot_at": capture.isoformat(),
                            "source_mode": "mock"})
    output = transform_batch(source, config)
    result, _ = read_package(output, "transformation", approved=False)
    assert result["decision"] == "REJECTED"



def test_local_warehouse_rolls_back_postload_failure(tmp_path, monkeypatch):
    import os
    from dataclasses import replace

    import pytest

    from pipelines.extraction.batch import stage_extraction
    from pipelines.load import runner
    from pipelines.load.target import warehouse_config
    from pipelines.transformation.batch import transform_batch

    database = os.environ.get("WAREHOUSE_TEST_DATABASE")
    if not database:
        pytest.skip("set WAREHOUSE_TEST_DATABASE to a prepared local demo/test database")
    assert database.endswith(("_test", "_demo")), "never run destructive fault tests on reporting data"
    target = replace(warehouse_config(local=True), dbname=database, allow_demo=True)
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    source = stage_extraction(date(2026, 10, 16), date(2026, 10, 16), config)
    initial = transform_batch(source, config)
    assert runner.load_batch(initial, target, tmp_path / "logs")["status"] == "SUCCESS"

    def contents():
        with target.connect() as connection:
            return {table: connection.execute(
                f"SELECT row_to_json(t)::text FROM dw_analytics.{table} t ORDER BY date_key").fetchall()
                    for table in runner.TABLES}

    before = contents()
    correction = transform_batch(source, config)
    def reject_after_writes(connection, frames):
        raise ValueError("simulated post-load financial mismatch")
    monkeypatch.setattr(runner, "validate_loaded", reject_after_writes)
    result = runner.load_batch(correction, target, tmp_path / "logs")
    assert result["status"] == "FAILED"
    assert contents() == before
    assert (tmp_path / "logs" / (result["load_run_id"] + ".json")).exists()
    assert all(c["loaded"] == 0 and c["rejected"] == c["received"] for c in result["tables"].values())
    with target.connect() as connection:
        assert connection.execute("SELECT count(*) FROM dw_analytics.load_log WHERE load_run_id=%s AND status='FAILED'",
                                  (result["load_run_id"],)).fetchone()[0] == 4



def test_local_warehouse_skips_identical_batches_and_rejects_stale_extractions(tmp_path):
    import os
    from dataclasses import replace

    import pytest

    from pipelines.extraction.batch import stage_extraction
    from pipelines.load.runner import load_batch
    from pipelines.load.target import warehouse_config
    from pipelines.transformation.batch import transform_batch

    database = os.environ.get("WAREHOUSE_TEST_DATABASE")
    if not database:
        pytest.skip("set WAREHOUSE_TEST_DATABASE for PostgreSQL integration")
    assert database.endswith(("_test", "_demo"))
    target = replace(warehouse_config(local=True), dbname=database, allow_demo=True)
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    old_source = stage_extraction(date(2026, 10, 16), date(2026, 10, 16), config)
    fresh_source = stage_extraction(date(2026, 10, 16), date(2026, 10, 16), config)
    fresh = transform_batch(fresh_source, config)
    first = load_batch(fresh, target, tmp_path / "logs")
    assert first["status"] == "SUCCESS", first
    duplicate = load_batch(fresh, target, tmp_path / "logs")
    assert duplicate["status"] == "SKIPPED", duplicate
    old_transform = transform_batch(old_source, config)
    stale = load_batch(old_transform, target, tmp_path / "logs")
    assert stale["status"] == "FAILED"
    assert "stale extraction" in stale["error_message"]
    assert all(count["loaded"] == 0 for count in stale["tables"].values())



def test_full_pipeline_dry_run_does_not_write_files(tmp_path):
    from pipelines.run import run_pipeline
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver"),
                          "ETL_LOG_DIR": str(tmp_path / "logs"),
                          "ETL_HANDOVER_DIR": str(tmp_path / "handover")})
    result = run_pipeline(date(2026, 10, 15), date(2026, 10, 16), config, dry_run=True)
    assert result["status"] == "DRY_RUN", result
    assert result["transformation"]["output_counts"]["fact_sales_summary"] == 2
    assert not list(tmp_path.iterdir())


def test_review_preserves_held_package_and_cannot_override_rejection(tmp_path):
    import pytest

    from pipelines.artifacts import file_digest, read_package, write_package
    from pipelines.extraction.batch import extract_batch
    from pipelines.transformation.batch import transform_batch
    from pipelines.transformation.review import approve
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    frames, captured = extract_batch(date(2026, 10, 16), date(2026, 10, 16), config)
    frames["inventory"].loc[0, "name"] = None
    source = write_package(config.etl.staging_dir, "Run_review", "extraction", frames,
                           {"dates": ["2026-10-16"], "snapshot_at": captured.isoformat(), "source_mode": "mock"})
    held = transform_batch(source, config)
    before = file_digest(held)
    metadata, _ = read_package(held, "transformation", approved=False)
    assert metadata["decision"] == "MANUAL_REVIEW"
    reviewed = approve(held, config, "Verified the unnamed inventory item with the operator")
    approved, _ = read_package(reviewed, "transformation")
    assert approved["review"]["reviewed_run_id"] == metadata["pipeline_run_id"]
    assert file_digest(held) == before
    with pytest.raises(ValueError, match="MANUAL_REVIEW"):
        approve(reviewed, config, "Cannot approve an already approved package")


def test_pipeline_os_lock_prevents_overlapping_runs(tmp_path):
    import pytest

    from pipelines.lock import pipeline_lock
    lock = tmp_path / "batch.lock"
    with pipeline_lock(lock), pytest.raises(ValueError, match="already running"), pipeline_lock(lock):
        pass
    with pipeline_lock(lock):
        pass  # OS ownership is released even though the lock file remains.



def test_local_financial_value_corruption_rolls_back_even_when_sql_constraints_pass(tmp_path, monkeypatch):
    import os
    from dataclasses import replace

    import pytest

    from pipelines.extraction.batch import stage_extraction
    from pipelines.load import runner
    from pipelines.load.target import warehouse_config
    from pipelines.transformation.batch import transform_batch
    database = os.environ.get("WAREHOUSE_TEST_DATABASE")
    if not database:
        pytest.skip("set WAREHOUSE_TEST_DATABASE for native financial reconciliation")
    assert database.endswith(("_test", "_demo"))
    target = replace(warehouse_config(local=True), dbname=database, allow_demo=True)
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    source = stage_extraction(date(2026, 10, 16), date(2026, 10, 16), config)
    manifest = transform_batch(source, config)
    with target.connect() as connection:
        before = connection.execute("SELECT * FROM dw_analytics.fact_sales_summary ORDER BY date_key").fetchall()
    original = runner.write_table
    def corrupt_financial_value(connection, table, frame, metadata):
        counts = original(connection, table, frame, metadata)
        if table == "fact_sales_summary":
            connection.execute("UPDATE dw_analytics.fact_sales_summary SET total_sales=total_sales+0.01,net_sales=net_sales+0.01 WHERE date_key=20261016")
        return counts
    monkeypatch.setattr(runner, "write_table", corrupt_financial_value)
    result = runner.load_batch(manifest, target, tmp_path / "logs")
    assert result["status"] == "FAILED"
    assert "reconciliation" in result["error_message"]
    with target.connect() as connection:
        assert connection.execute("SELECT * FROM dw_analytics.fact_sales_summary ORDER BY date_key").fetchall() == before



def test_loader_rejects_orphan_dates_before_connecting(tmp_path):
    import pytest

    from pipelines.artifacts import read_package
    from pipelines.extraction.batch import stage_extraction
    from pipelines.load.runner import validate_input
    from pipelines.transformation.batch import transform_batch
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    source = stage_extraction(date(2026, 10, 16), date(2026, 10, 16), config)
    output = transform_batch(source, config)
    manifest, frames = read_package(output, "transformation")
    frames["dim_date"] = frames["dim_date"].loc[frames["dim_date"]["date_key"] != 20261016]
    with pytest.raises(ValueError, match="referential"):
        validate_input(manifest, frames)



def test_source_packages_preserve_unconstrained_numeric_precision(tmp_path):
    from decimal import Decimal

    import pandas as pd

    from pipelines.artifacts import read_package, write_package
    from pipelines.extraction.batch import extract_batch
    from pipelines.transformation.batch import transform_batch
    config = load_config({"ETL_MOCK_MODE": "true", "ETL_STAGING_DIR": str(tmp_path / "bronze"),
                          "ETL_SILVER_DIR": str(tmp_path / "silver")})
    raw, captured = extract_batch(date(2026, 10, 16), date(2026, 10, 16), config)
    raw["inventory"] = pd.DataFrame({"item_id": ["precise"], "name": ["Exact"],
                                    "stock_quantity": [Decimal("1E-100")],
                                    "low_stock_threshold": [Decimal("2E-100")],
                                    "unit": ["kg"], "is_active": [True]})
    source = write_package(config.etl.staging_dir, "Run_precision", "extraction", raw,
                           {"dates": ["2026-10-16"], "snapshot_at": captured.isoformat(), "source_mode": "mock"})
    _, sealed = read_package(source, "extraction")
    assert Decimal(sealed["inventory"].iloc[0]["stock_quantity"]) == Decimal("1E-100")
    output = transform_batch(source, config)
    _, frames = read_package(output, "transformation")
    inventory = frames["fact_inventory_summary"].iloc[0]
    assert inventory["total_items"] == 1
    assert inventory["low_stock_items"] == 1
    assert inventory["out_of_stock_items"] == 0
