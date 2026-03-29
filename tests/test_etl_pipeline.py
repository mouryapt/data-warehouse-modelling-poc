import pytest
from etl.etl_pipeline import (
    PipelineStatus, TransformationType, NullStrategy, SourceFormat,
    ColumnMapping, ETLStage, ETLPipelineRun, ETLPipelineManager
)


# Enum tests
def test_pipeline_status_pending():
    assert PipelineStatus.PENDING.value == "pending"

def test_pipeline_status_running():
    assert PipelineStatus.RUNNING.value == "running"

def test_pipeline_status_success():
    assert PipelineStatus.SUCCESS.value == "success"

def test_pipeline_status_failed():
    assert PipelineStatus.FAILED.value == "failed"

def test_pipeline_status_cancelled():
    assert PipelineStatus.CANCELLED.value == "cancelled"

def test_transformation_type_rename():
    assert TransformationType.RENAME.value == "rename"

def test_transformation_type_cast():
    assert TransformationType.CAST.value == "cast"

def test_transformation_type_derive():
    assert TransformationType.DERIVE.value == "derive"

def test_transformation_type_lookup():
    assert TransformationType.LOOKUP.value == "lookup"

def test_transformation_type_cleanse():
    assert TransformationType.CLEANSE.value == "cleanse"

def test_null_strategy_reject():
    assert NullStrategy.REJECT.value == "reject"

def test_null_strategy_default_value():
    assert NullStrategy.DEFAULT_VALUE.value == "default_value"

def test_null_strategy_propagate():
    assert NullStrategy.PROPAGATE.value == "propagate"

def test_null_strategy_flag():
    assert NullStrategy.FLAG.value == "flag"

def test_source_format_csv():
    assert SourceFormat.CSV.value == "csv"

def test_source_format_parquet():
    assert SourceFormat.PARQUET.value == "parquet"

def test_source_format_delta():
    assert SourceFormat.DELTA.value == "delta"

def test_source_format_avro():
    assert SourceFormat.AVRO.value == "avro"


# ColumnMapping tests
def test_column_mapping_creation():
    m = ColumnMapping("src_col", "tgt_col", TransformationType.RENAME, NullStrategy.PROPAGATE)
    assert m.source_col == "src_col"
    assert m.target_col == "tgt_col"

def test_is_direct_copy_true():
    m = ColumnMapping("col", "col", TransformationType.RENAME, NullStrategy.PROPAGATE)
    assert m.is_direct_copy is True

def test_is_direct_copy_false_diff_name():
    m = ColumnMapping("src", "tgt", TransformationType.RENAME, NullStrategy.PROPAGATE)
    assert m.is_direct_copy is False

def test_requires_transformation_cast():
    m = ColumnMapping("x", "y", TransformationType.CAST, NullStrategy.PROPAGATE)
    assert m.requires_transformation is True

def test_requires_transformation_rename():
    m = ColumnMapping("x", "x", TransformationType.RENAME, NullStrategy.PROPAGATE)
    assert m.requires_transformation is False

def test_has_null_handling_reject():
    m = ColumnMapping("x", "y", TransformationType.CAST, NullStrategy.REJECT)
    assert m.has_null_handling is True

def test_has_null_handling_propagate():
    m = ColumnMapping("x", "y", TransformationType.CAST, NullStrategy.PROPAGATE)
    assert m.has_null_handling is False

def test_is_lookup_transform_true():
    m = ColumnMapping("x", "y", TransformationType.LOOKUP, NullStrategy.REJECT)
    assert m.is_lookup_transform is True

def test_is_lookup_transform_false():
    m = ColumnMapping("x", "y", TransformationType.CAST, NullStrategy.REJECT)
    assert m.is_lookup_transform is False


# ETLStage tests
def make_stage():
    stage = ETLStage("stg_1", "Bronze Ingestion", SourceFormat.CSV)
    stage.add_mapping(ColumnMapping("cust_id", "customer_id", TransformationType.RENAME, NullStrategy.REJECT))
    stage.add_mapping(ColumnMapping("rev", "revenue", TransformationType.CAST, NullStrategy.DEFAULT_VALUE))
    stage.add_mapping(ColumnMapping("raw_name", "clean_name", TransformationType.CLEANSE, NullStrategy.FLAG))
    stage.add_mapping(ColumnMapping("ref_col", "lookup_result", TransformationType.LOOKUP, NullStrategy.REJECT))
    stage.add_mapping(ColumnMapping("calc", "derived_val", TransformationType.DERIVE, NullStrategy.PROPAGATE))
    return stage

def test_stage_mapping_count():
    stage = make_stage()
    assert stage.mapping_count == 5

def test_stage_duplicate_mapping_raises():
    stage = make_stage()
    with pytest.raises(ValueError, match="Duplicate"):
        stage.add_mapping(ColumnMapping("cust_id", "x", TransformationType.CAST, NullStrategy.PROPAGATE))

def test_stage_get_mapping():
    stage = make_stage()
    m = stage.get_mapping("rev")
    assert m.target_col == "revenue"

def test_stage_get_mapping_not_found():
    stage = make_stage()
    with pytest.raises(KeyError):
        stage.get_mapping("nonexistent")

def test_stage_lookup_mappings_count():
    stage = make_stage()
    assert len(stage.lookup_mappings) == 1

def test_stage_derived_columns_count():
    stage = make_stage()
    assert len(stage.derived_columns) == 1

def test_stage_null_handling_columns():
    stage = make_stage()
    handled = stage.columns_requiring_null_handling
    assert len(handled) == 4


# ETLPipelineRun tests
def test_run_initial_status():
    run = ETLPipelineRun("run_001", "sales_pipeline")
    assert run.status == PipelineStatus.PENDING

def test_run_start():
    run = ETLPipelineRun("run_002", "sales_pipeline")
    run.start()
    assert run.status == PipelineStatus.RUNNING
    assert run.started_at is not None

def test_run_complete_success():
    run = ETLPipelineRun("run_003", "sales_pipeline")
    run.start()
    run.complete(1000, 980, 20)
    assert run.is_success is True
    assert run.rows_in == 1000
    assert run.rows_out == 980
    assert run.rows_rejected == 20

def test_run_fail():
    run = ETLPipelineRun("run_004", "sales_pipeline")
    run.start()
    run.fail("Connection timeout")
    assert run.is_failed is True
    assert run.error_message == "Connection timeout"

def test_run_cancel():
    run = ETLPipelineRun("run_005", "sales_pipeline")
    run.start()
    run.cancel()
    assert run.status == PipelineStatus.CANCELLED

def test_run_is_complete_after_success():
    run = ETLPipelineRun("run_006", "test")
    run.start()
    run.complete(100, 100, 0)
    assert run.is_complete is True

def test_run_is_complete_pending_false():
    run = ETLPipelineRun("run_007", "test")
    assert run.is_complete is False

def test_rejection_rate():
    run = ETLPipelineRun("run_008", "test")
    run.start()
    run.complete(1000, 900, 100)
    assert abs(run.rejection_rate - 0.1) < 1e-9

def test_rejection_rate_zero_rows():
    run = ETLPipelineRun("run_009", "test")
    assert run.rejection_rate == 0.0

def test_throughput_rate():
    run = ETLPipelineRun("run_010", "test")
    run.start()
    run.complete(1000, 950, 50)
    assert abs(run.throughput_rate - 0.95) < 1e-9

def test_duration_seconds_not_none():
    run = ETLPipelineRun("run_011", "test")
    run.start()
    run.complete(100, 100, 0)
    assert run.duration_seconds is not None
    assert run.duration_seconds >= 0

def test_duration_seconds_none_if_pending():
    run = ETLPipelineRun("run_012", "test")
    assert run.duration_seconds is None


# ETLPipelineManager tests
def make_manager():
    mgr = ETLPipelineManager("mgr_001")
    stage1 = ETLStage("s1", "Bronze", SourceFormat.PARQUET)
    stage2 = ETLStage("s2", "Silver", SourceFormat.DELTA)
    mgr.register_stage(stage1)
    mgr.register_stage(stage2)

    run1 = ETLPipelineRun("r1", "pipeline_a")
    run1.start()
    run1.complete(1000, 990, 10)
    mgr.add_run(run1)

    run2 = ETLPipelineRun("r2", "pipeline_b")
    run2.start()
    run2.fail("Schema mismatch")
    mgr.add_run(run2)

    return mgr

def test_manager_register_stage():
    mgr = make_manager()
    assert mgr.get_stage("s1").stage_name == "Bronze"

def test_manager_duplicate_stage_raises():
    mgr = make_manager()
    with pytest.raises(ValueError, match="Duplicate"):
        mgr.register_stage(ETLStage("s1", "Dup", SourceFormat.CSV))

def test_manager_get_stage_not_found():
    mgr = make_manager()
    with pytest.raises(KeyError):
        mgr.get_stage("nonexistent")

def test_manager_add_run():
    mgr = make_manager()
    assert len(mgr.successful_runs) == 1

def test_manager_duplicate_run_raises():
    mgr = make_manager()
    with pytest.raises(ValueError, match="Duplicate"):
        run = ETLPipelineRun("r1", "dup")
        mgr.add_run(run)

def test_manager_successful_runs():
    mgr = make_manager()
    assert len(mgr.successful_runs) == 1
    assert mgr.successful_runs[0].run_id == "r1"

def test_manager_failed_runs():
    mgr = make_manager()
    assert len(mgr.failed_runs) == 1
    assert mgr.failed_runs[0].run_id == "r2"

def test_manager_average_rejection_rate():
    mgr = make_manager()
    rate = mgr.average_rejection_rate
    assert abs(rate - 0.01) < 1e-9

def test_manager_total_rows_processed():
    mgr = make_manager()
    assert mgr.total_rows_processed == 990

def test_manager_summary_keys():
    mgr = make_manager()
    s = mgr.summary
    assert "manager_id" in s
    assert "total_stages" in s
    assert "successful_runs" in s

def test_manager_summary_values():
    mgr = make_manager()
    s = mgr.summary
    assert s["manager_id"] == "mgr_001"
    assert s["total_stages"] == 2
    assert s["total_runs"] == 2
    assert s["successful_runs"] == 1
    assert s["failed_runs"] == 1
