from enum import Enum
from src.schema.schema import Field


class TableName(str, Enum):
    customer = "customer"


# Technical columns created by transform(), not present in input CSV.
LINEAGE_TYPES = {
    "_source_file": "string",
    "_source_row": "bigint",
    "_batch_id": "bigint",
    "_batch_date": "date",
    "_source": "string",
    "_run_id": "string",
    "_ingested_at": "timestamp",
}
SUPPORTED_TYPES = {"string", "bigint", "date", "timestamp"}


def registered_table(name):
    try:
        return TableName(name)
    except ValueError:
        raise ValueError(f"Table folder '{name}' is not registered") from None


def get_schema(spark, target, table_name):
    """Get CSV column names, types and nullability from the target DDL."""
    registered_table(table_name)
    schema = spark.table(target).schema
    actual = {field.name: field.dataType.simpleString() for field in schema}
    for name, dtype in LINEAGE_TYPES.items():
        if actual.get(name) != dtype:
            raise ValueError(f"{target}: missing or invalid lineage column {name}")
    # Read DDL nullability and order from Unity Catalog, not the CSV or
    # Spark's read plan (which may widen nullability).
    catalog, database, name = target.split(".")
    columns = spark.sql(f"""
        SELECT column_name AS column_name, is_nullable AS is_nullable
        FROM {catalog}.information_schema.columns
        WHERE table_schema = :database AND table_name = :name
        ORDER BY ordinal_position
    """, args={"database": database.lower(), "name": name.lower()}).collect()
    if [row.column_name for row in columns] != [field.name for field in schema]:
        raise ValueError(f"{target}: cannot resolve the complete target DDL")

    fields = []
    for row in columns:
        if row.column_name in LINEAGE_TYPES:
            continue
        dtype = actual[row.column_name]
        if dtype not in SUPPORTED_TYPES:
            raise ValueError(f"{target}: unsupported DDL type {dtype}")
        if row.is_nullable not in ("YES", "NO"):
            raise ValueError(f"{target}: unknown DDL nullability")
        fields.append(Field(row.column_name, dtype, row.is_nullable == "NO"))
    if not fields:
        raise ValueError(f"{target}: no business columns")
    return tuple(fields)
