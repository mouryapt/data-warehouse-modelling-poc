#!/usr/bin/env python3
"""
etl_pipeline.py - ETL pipeline orchestration for dimensional warehouse loading.
Demonstrates PipelineStatus, TransformationType, NullStrategy, SourceFormat enums;
ColumnMapping, ETLStage, ETLPipelineRun, ETLPipelineManager dataclasses.
"""

from enum import Enum
from dataclasses import dataclass, field
from typing import Dict, Optional, Any
from datetime import datetime


class PipelineStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


class TransformationType(Enum):
    RENAME = "rename"
    CAST = "cast"
    DERIVE = "derive"
    FILTER = "filter"
    AGGREGATE = "aggregate"
    LOOKUP = "lookup"
    CLEANSE = "cleanse"


class NullStrategy(Enum):
    REJECT = "reject"
    DEFAULT_VALUE = "default_value"
    PROPAGATE = "propagate"
    FLAG = "flag"


class SourceFormat(Enum):
    CSV = "csv"
    PARQUET = "parquet"
    JSON = "json"
    DELTA = "delta"
    AVRO = "avro"
    ORC = "orc"


@dataclass
class ColumnMapping:
    source_col: str
    target_col: str
    transformation: TransformationType
    null_strategy: NullStrategy

    @property
    def is_direct_copy(self):
        return self.source_col == self.target_col and self.transformation == TransformationType.RENAME

    @property
    def requires_transformation(self):
        return self.transformation not in (TransformationType.RENAME,)

    @property
    def has_null_handling(self):
        return self.null_strategy != NullStrategy.PROPAGATE

    @property
    def is_lookup_transform(self):
        return self.transformation == TransformationType.LOOKUP


@dataclass
class ETLStage:
    stage_id: str
    stage_name: str
    source_format: SourceFormat
    _mappings: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)

    def add_mapping(self, mapping: ColumnMapping):
        if mapping.source_col in self._mappings:
            raise ValueError(f"Duplicate mapping for source_col: {mapping.source_col}")
        self._mappings[mapping.source_col] = mapping

    def get_mapping(self, source_col: str) -> ColumnMapping:
        if source_col not in self._mappings:
            raise KeyError(f"Mapping not found: {source_col}")
        return self._mappings[source_col]

    @property
    def mapping_count(self):
        return len(self._mappings)

    @property
    def lookup_mappings(self):
        return [m for m in self._mappings.values() if m.is_lookup_transform]

    @property
    def derived_columns(self):
        return [m for m in self._mappings.values() if m.transformation == TransformationType.DERIVE]

    @property
    def columns_requiring_null_handling(self):
        return [m for m in self._mappings.values() if m.has_null_handling]


@dataclass
class ETLPipelineRun:
    run_id: str
    pipeline_name: str
    status: PipelineStatus = PipelineStatus.PENDING
    rows_in: int = 0
    rows_out: int = 0
    rows_rejected: int = 0
    error_message: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None

    def start(self):
        self.status = PipelineStatus.RUNNING
        self.started_at = datetime.utcnow()

    def complete(self, rows_in: int, rows_out: int, rows_rejected: int):
        self.status = PipelineStatus.SUCCESS
        self.rows_in = rows_in
        self.rows_out = rows_out
        self.rows_rejected = rows_rejected
        self.completed_at = datetime.utcnow()

    def fail(self, error_msg: str):
        self.status = PipelineStatus.FAILED
        self.error_message = error_msg
        self.completed_at = datetime.utcnow()

    def cancel(self):
        self.status = PipelineStatus.CANCELLED
        self.completed_at = datetime.utcnow()

    @property
    def is_success(self):
        return self.status == PipelineStatus.SUCCESS

    @property
    def is_failed(self):
        return self.status == PipelineStatus.FAILED

    @property
    def is_complete(self):
        return self.status in (PipelineStatus.SUCCESS, PipelineStatus.FAILED, PipelineStatus.CANCELLED)

    @property
    def rejection_rate(self):
        if self.rows_in == 0:
            return 0.0
        return self.rows_rejected / self.rows_in

    @property
    def throughput_rate(self):
        if self.rows_in == 0:
            return 0.0
        return self.rows_out / self.rows_in

    @property
    def duration_seconds(self):
        if self.started_at is None or self.completed_at is None:
            return None
        return (self.completed_at - self.started_at).total_seconds()


@dataclass
class ETLPipelineManager:
    manager_id: str
    _stages: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)
    _runs: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)

    def register_stage(self, stage: ETLStage):
        if stage.stage_id in self._stages:
            raise ValueError(f"Duplicate stage: {stage.stage_id}")
        self._stages[stage.stage_id] = stage

    def get_stage(self, stage_id: str) -> ETLStage:
        if stage_id not in self._stages:
            raise KeyError(f"Stage not found: {stage_id}")
        return self._stages[stage_id]

    def add_run(self, run: ETLPipelineRun):
        if run.run_id in self._runs:
            raise ValueError(f"Duplicate run: {run.run_id}")
        self._runs[run.run_id] = run

    def get_run(self, run_id: str) -> ETLPipelineRun:
        if run_id not in self._runs:
            raise KeyError(f"Run not found: {run_id}")
        return self._runs[run_id]

    @property
    def successful_runs(self):
        return [r for r in self._runs.values() if r.is_success]

    @property
    def failed_runs(self):
        return [r for r in self._runs.values() if r.is_failed]

    @property
    def average_rejection_rate(self):
        complete = [r for r in self._runs.values() if r.is_complete and r.rows_in > 0]
        if not complete:
            return 0.0
        return sum(r.rejection_rate for r in complete) / len(complete)

    @property
    def total_rows_processed(self):
        return sum(r.rows_out for r in self._runs.values() if r.is_success)

    @property
    def summary(self) -> Dict[str, Any]:
        return {
            "manager_id": self.manager_id,
            "total_stages": len(self._stages),
            "total_runs": len(self._runs),
            "successful_runs": len(self.successful_runs),
            "failed_runs": len(self.failed_runs),
            "total_rows_processed": self.total_rows_processed,
            "average_rejection_rate": self.average_rejection_rate,
        }
