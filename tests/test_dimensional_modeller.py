import pytest
from modelling.dimensional_modeller import (
    SchemaType, SCDType, TableRole, GrainType, ColumnType,
    DimensionColumn, FactColumn, DimensionalTable, DataWarehouseSchema
)


# Enum tests
def test_schema_type_star():
    assert SchemaType.STAR.value == "star"

def test_schema_type_snowflake():
    assert SchemaType.SNOWFLAKE.value == "snowflake"

def test_schema_type_galaxy():
    assert SchemaType.GALAXY.value == "galaxy"

def test_schema_type_data_vault():
    assert SchemaType.DATA_VAULT.value == "data_vault"

def test_scd_type1():
    assert SCDType.TYPE1.value == "type1"

def test_scd_type2():
    assert SCDType.TYPE2.value == "type2"

def test_scd_type3():
    assert SCDType.TYPE3.value == "type3"

def test_scd_type4():
    assert SCDType.TYPE4.value == "type4"

def test_table_role_fact():
    assert TableRole.FACT.value == "fact"

def test_table_role_dimension():
    assert TableRole.DIMENSION.value == "dimension"

def test_table_role_bridge():
    assert TableRole.BRIDGE.value == "bridge"

def test_table_role_outrigger():
    assert TableRole.OUTRIGGER.value == "outrigger"

def test_grain_type_transaction():
    assert GrainType.TRANSACTION.value == "transaction"

def test_grain_type_snapshot():
    assert GrainType.SNAPSHOT.value == "snapshot"

def test_grain_type_accumulating():
    assert GrainType.ACCUMULATING.value == "accumulating"

def test_column_type_natural_key():
    assert ColumnType.NATURAL_KEY.value == "natural_key"

def test_column_type_surrogate_key():
    assert ColumnType.SURROGATE_KEY.value == "surrogate_key"

def test_column_type_measure():
    assert ColumnType.MEASURE.value == "measure"

def test_column_type_date_key():
    assert ColumnType.DATE_KEY.value == "date_key"


# DimensionColumn tests
def test_dimension_column_creation():
    col = DimensionColumn("customer_key", ColumnType.SURROGATE_KEY, is_nullable=False, scd_type=SCDType.TYPE2)
    assert col.col_name == "customer_key"
    assert col.col_type == ColumnType.SURROGATE_KEY
    assert col.is_nullable is False
    assert col.scd_type == SCDType.TYPE2

def test_dimension_column_defaults():
    col = DimensionColumn("attr_col", ColumnType.ATTRIBUTE)
    assert col.is_nullable is True
    assert col.scd_type is None

def test_dimension_column_natural_key():
    col = DimensionColumn("biz_key", ColumnType.NATURAL_KEY, is_nullable=False)
    assert col.col_type == ColumnType.NATURAL_KEY


# FactColumn tests
def test_fact_column_creation():
    col = FactColumn("revenue", ColumnType.MEASURE, is_measure=True)
    assert col.col_name == "revenue"
    assert col.is_measure is True
    assert col.is_foreign_key is False
    assert col.is_degenerate is False

def test_fact_column_foreign_key():
    col = FactColumn("customer_key", ColumnType.SURROGATE_KEY, is_foreign_key=True)
    assert col.is_foreign_key is True

def test_fact_column_degenerate():
    col = FactColumn("order_number", ColumnType.DEGENERATE, is_degenerate=True)
    assert col.is_degenerate is True


# DimensionalTable helpers
def make_customer_dim():
    tbl = DimensionalTable("dim_customer", TableRole.DIMENSION, SchemaType.STAR, GrainType.SNAPSHOT)
    tbl.add_column(DimensionColumn("customer_sk", ColumnType.SURROGATE_KEY, is_nullable=False))
    tbl.add_column(DimensionColumn("customer_bk", ColumnType.NATURAL_KEY, is_nullable=False))
    tbl.add_column(DimensionColumn("full_name", ColumnType.ATTRIBUTE))
    tbl.add_column(DimensionColumn("date_key", ColumnType.DATE_KEY))
    return tbl

def make_sales_fact():
    tbl = DimensionalTable("fact_sales", TableRole.FACT, SchemaType.STAR, GrainType.TRANSACTION)
    tbl.add_column(FactColumn("customer_sk", ColumnType.SURROGATE_KEY, is_foreign_key=True))
    tbl.add_column(FactColumn("revenue", ColumnType.MEASURE, is_measure=True))
    tbl.add_column(FactColumn("units_sold", ColumnType.MEASURE, is_measure=True))
    tbl.add_column(FactColumn("order_no", ColumnType.DEGENERATE, is_degenerate=True))
    return tbl


def test_table_add_column():
    tbl = make_customer_dim()
    assert tbl.column_count == 4

def test_table_duplicate_column_raises():
    tbl = make_customer_dim()
    with pytest.raises(ValueError, match="Duplicate"):
        tbl.add_column(DimensionColumn("customer_sk", ColumnType.ATTRIBUTE))

def test_table_get_column():
    tbl = make_customer_dim()
    col = tbl.get_column("full_name")
    assert col.col_name == "full_name"

def test_table_get_column_not_found_raises():
    tbl = make_customer_dim()
    with pytest.raises(ValueError, match="not found"):
        tbl.get_column("nonexistent")

def test_dimension_columns_property():
    tbl = make_customer_dim()
    assert len(tbl.dimension_columns) == 4

def test_fact_columns_property():
    tbl = make_sales_fact()
    assert len(tbl.fact_columns) == 4

def test_surrogate_keys():
    tbl = make_customer_dim()
    assert len(tbl.surrogate_keys) == 1
    assert tbl.surrogate_keys[0].col_name == "customer_sk"

def test_natural_keys():
    tbl = make_customer_dim()
    assert len(tbl.natural_keys) == 1

def test_measures():
    tbl = make_sales_fact()
    assert len(tbl.measures) == 2

def test_is_fact():
    tbl = make_sales_fact()
    assert tbl.is_fact is True
    assert tbl.is_dimension is False

def test_is_dimension():
    tbl = make_customer_dim()
    assert tbl.is_dimension is True
    assert tbl.is_fact is False

def test_has_scd_type2_false():
    tbl = make_customer_dim()
    assert tbl.has_scd_type2 is False

def test_has_scd_type2_true():
    tbl = DimensionalTable("dim_product", TableRole.DIMENSION, SchemaType.STAR, GrainType.SNAPSHOT)
    tbl.add_column(DimensionColumn("product_sk", ColumnType.SURROGATE_KEY, scd_type=SCDType.TYPE2))
    assert tbl.has_scd_type2 is True

def test_has_date_keys_true():
    tbl = make_customer_dim()
    assert tbl.has_date_keys is True

def test_has_date_keys_false():
    tbl = make_sales_fact()
    assert tbl.has_date_keys is False

def test_column_count():
    tbl = make_customer_dim()
    assert tbl.column_count == 4


# DataWarehouseSchema tests
def make_schema():
    schema = DataWarehouseSchema("sales_dw")
    schema.add_table(make_customer_dim())
    schema.add_table(make_sales_fact())
    return schema

def test_schema_add_table():
    schema = make_schema()
    assert len(schema.fact_tables) == 1
    assert len(schema.dimension_tables) == 1

def test_schema_duplicate_table_raises():
    schema = make_schema()
    with pytest.raises(ValueError, match="Duplicate"):
        schema.add_table(make_customer_dim())

def test_schema_get_table():
    schema = make_schema()
    tbl = schema.get_table("fact_sales")
    assert tbl.table_name == "fact_sales"

def test_schema_get_table_not_found():
    schema = make_schema()
    with pytest.raises(KeyError):
        schema.get_table("nonexistent")

def test_schema_get_by_role():
    schema = make_schema()
    facts = schema.get_by_role(TableRole.FACT)
    assert len(facts) == 1

def test_schema_total_column_count():
    schema = make_schema()
    assert schema.total_column_count == 8

def test_schema_is_star_schema():
    schema = make_schema()
    assert schema.is_star_schema is True
    assert schema.is_snowflake_schema is False

def test_schema_is_snowflake_schema():
    schema = DataWarehouseSchema("sf_dw")
    tbl = DimensionalTable("dim_x", TableRole.DIMENSION, SchemaType.SNOWFLAKE, GrainType.SNAPSHOT)
    schema.add_table(tbl)
    assert schema.is_snowflake_schema is True

def test_schema_summary_keys():
    schema = make_schema()
    s = schema.summary
    assert "schema_name" in s
    assert "total_tables" in s
    assert "fact_tables" in s
    assert "total_columns" in s

def test_schema_summary_values():
    schema = make_schema()
    s = schema.summary
    assert s["schema_name"] == "sales_dw"
    assert s["total_tables"] == 2

def test_bridge_table_role():
    tbl = DimensionalTable("bridge_tbl", TableRole.BRIDGE, SchemaType.GALAXY, GrainType.ACCUMULATING)
    schema = DataWarehouseSchema("galaxy_dw")
    schema.add_table(tbl)
    bridges = schema.get_by_role(TableRole.BRIDGE)
    assert len(bridges) == 1

def test_outrigger_table_role():
    tbl = DimensionalTable("outrig", TableRole.OUTRIGGER, SchemaType.SNOWFLAKE, GrainType.SNAPSHOT)
    schema = DataWarehouseSchema("sf2")
    schema.add_table(tbl)
    outriggers = schema.get_by_role(TableRole.OUTRIGGER)
    assert len(outriggers) == 1

def test_data_vault_schema_type():
    tbl = DimensionalTable("hub_customer", TableRole.DIMENSION, SchemaType.DATA_VAULT, GrainType.TRANSACTION)
    assert tbl.schema_type == SchemaType.DATA_VAULT
