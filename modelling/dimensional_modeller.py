#!/usr/bin/env python3
"""
dimensional_modeller.py - Kimball-style dimensional modelling primitives.
Demonstrates SchemaType, SCDType, TableRole, GrainType, ColumnType enums;
DimensionColumn, FactColumn, DimensionalTable, DataWarehouseSchema dataclasses.
"""

from enum import Enum
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any


class SchemaType(Enum):
    STAR = "star"
    SNOWFLAKE = "snowflake"
    GALAXY = "galaxy"
    DATA_VAULT = "data_vault"


class SCDType(Enum):
    TYPE1 = "type1"
    TYPE2 = "type2"
    TYPE3 = "type3"
    TYPE4 = "type4"


class TableRole(Enum):
    FACT = "fact"
    DIMENSION = "dimension"
    BRIDGE = "bridge"
    OUTRIGGER = "outrigger"


class GrainType(Enum):
    TRANSACTION = "transaction"
    SNAPSHOT = "snapshot"
    ACCUMULATING = "accumulating"


class ColumnType(Enum):
    NATURAL_KEY = "natural_key"
    SURROGATE_KEY = "surrogate_key"
    DEGENERATE = "degenerate"
    MEASURE = "measure"
    ATTRIBUTE = "attribute"
    DATE_KEY = "date_key"


@dataclass
class DimensionColumn:
    col_name: str
    col_type: ColumnType
    is_nullable: bool = True
    scd_type: Optional[SCDType] = None


@dataclass
class FactColumn:
    col_name: str
    col_type: ColumnType
    is_measure: bool = False
    is_foreign_key: bool = False
    is_degenerate: bool = False


@dataclass
class DimensionalTable:
    table_name: str
    role: TableRole
    schema_type: SchemaType
    grain: GrainType
    _columns: List = field(default_factory=list, init=False, repr=False)

    def add_column(self, col):
        for existing in self._columns:
            if existing.col_name == col.col_name:
                raise ValueError(f"Duplicate column: {col.col_name}")
        self._columns.append(col)

    def get_column(self, col_name: str):
        for col in self._columns:
            if col.col_name == col_name:
                return col
        raise ValueError(f"Column not found: {col_name}")

    @property
    def dimension_columns(self):
        return [c for c in self._columns if isinstance(c, DimensionColumn)]

    @property
    def fact_columns(self):
        return [c for c in self._columns if isinstance(c, FactColumn)]

    @property
    def surrogate_keys(self):
        return [c for c in self._columns if c.col_type == ColumnType.SURROGATE_KEY]

    @property
    def natural_keys(self):
        return [c for c in self._columns if c.col_type == ColumnType.NATURAL_KEY]

    @property
    def measures(self):
        return [c for c in self._columns if isinstance(c, FactColumn) and c.is_measure]

    @property
    def is_fact(self):
        return self.role == TableRole.FACT

    @property
    def is_dimension(self):
        return self.role == TableRole.DIMENSION

    @property
    def has_scd_type2(self):
        return any(
            isinstance(c, DimensionColumn) and c.scd_type == SCDType.TYPE2
            for c in self._columns
        )

    @property
    def column_count(self):
        return len(self._columns)

    @property
    def has_date_keys(self):
        return any(c.col_type == ColumnType.DATE_KEY for c in self._columns)


@dataclass
class DataWarehouseSchema:
    schema_name: str
    _tables: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)

    def add_table(self, table):
        if table.table_name in self._tables:
            raise ValueError(f"Duplicate table: {table.table_name}")
        self._tables[table.table_name] = table

    def get_table(self, table_name: str):
        if table_name not in self._tables:
            raise KeyError(f"Table not found: {table_name}")
        return self._tables[table_name]

    @property
    def fact_tables(self):
        return [t for t in self._tables.values() if t.is_fact]

    @property
    def dimension_tables(self):
        return [t for t in self._tables.values() if t.is_dimension]

    def get_by_role(self, role: TableRole):
        return [t for t in self._tables.values() if t.role == role]

    @property
    def total_column_count(self):
        return sum(t.column_count for t in self._tables.values())

    @property
    def is_star_schema(self):
        return all(t.schema_type == SchemaType.STAR for t in self._tables.values())

    @property
    def is_snowflake_schema(self):
        return all(t.schema_type == SchemaType.SNOWFLAKE for t in self._tables.values())

    @property
    def summary(self) -> Dict[str, Any]:
        return {
            "schema_name": self.schema_name,
            "total_tables": len(self._tables),
            "fact_tables": len(self.fact_tables),
            "dimension_tables": len(self.dimension_tables),
            "total_columns": self.total_column_count,
            "is_star_schema": self.is_star_schema,
            "is_snowflake_schema": self.is_snowflake_schema,
        }
