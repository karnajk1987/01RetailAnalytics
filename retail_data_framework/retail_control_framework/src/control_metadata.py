from delta.tables import DeltaTable
from pyspark.sql import functions as F
from src.models import TableConfig
from src.retry import retry


class ControlMetadata:
    def __init__(self, spark, table, retry_config):
        self.spark, self.table = spark, table
        self.retry_config = retry_config

    def _key(self, batch, table_name):
        return ((F.col("id") == batch.id) & (F.col("source") == batch.source)
                & (F.col("table_name") == table_name))

    def get_or_register(self, batch, table_name, raw_root, target):
        # Called after the notebook claims the source/ID lock.
        existing = self.spark.table(self.table).where(
            self._key(batch, table_name)).limit(2).collect()
        if not existing:
            args = {"id": batch.id, "table_name": table_name,
                    "source": batch.source, "raw_root": raw_root, "target": target}
            retry(lambda: self.spark.sql(f"""
                MERGE INTO {self.table} t
                USING (SELECT CAST(:id AS BIGINT) AS id,
                              :table_name AS table_name, :source AS source,
                              :raw_root AS raw_root, :target AS target) s
                ON t.id = s.id AND t.source = s.source AND t.table_name = s.table_name
                WHEN NOT MATCHED THEN INSERT
                    (id, table_name, source, raw_root, target, enabled, loaded, status)
                VALUES (s.id, s.table_name, s.source, s.raw_root, s.target,
                        true, false, 'NEW')
            """, args=args).collect(), self.retry_config, "register metadata")

        rows = self.spark.table(self.table).where(
            self._key(batch, table_name)).limit(2).collect()
        if len(rows) != 1:
            raise ValueError("Expected one metadata row per source, ID and table")
        row = rows[0]
        if not row.enabled or row.source != batch.source:
            raise ValueError("ID/table disabled or source does not match")
        if (row.raw_root.rstrip("/"), row.target) != (raw_root.rstrip("/"), target):
            raise ValueError("Registered source path or target does not match")
        return TableConfig(row.id, row.source, row.table_name, raw_root, row.target, row.loaded)

    def _update(self, batch, table_name, values, name, owner=None):
        condition = self._key(batch, table_name)
        if owner is not None:
            condition = condition & (F.col("active_owner") == owner)
        retry(lambda: DeltaTable.forName(self.spark, self.table).update(
            condition=condition, set=values), self.retry_config, name)

    def start(self, batch, table_name, owner):
        self._update(batch, table_name, {
            "status": F.lit("WRITING"), "active_owner": F.lit(owner),
            "active_run_id": F.lit(batch.run_id)}, "start metadata")

    def complete(self, batch, table_name, owner, count, load_type):
        self._update(batch, table_name, {
            "loaded": F.lit(True), "status": F.lit("SUCCEEDED"),
            "active_owner": F.lit(None).cast("string"),
            "active_run_id": F.lit(None).cast("string"),
            "last_run_id": F.lit(batch.run_id),
            "last_load_type": F.lit(load_type.value),
            "last_row_count": F.lit(count).cast("long"),
            "last_success_at": F.current_timestamp()}, "complete metadata", owner)

    def fail(self, batch, table_name, owner):
        self._update(batch, table_name, {
            "status": F.lit("FAILED"),
            "active_owner": F.lit(None).cast("string"),
            "active_run_id": F.lit(None).cast("string")}, "mark failed", owner)
