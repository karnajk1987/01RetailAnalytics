from uuid import uuid4
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from src.retry import retry


class BatchBusyError(RuntimeError):
    pass


class BatchLock:
    def __init__(self, spark, table, retry_config):
        self.spark, self.table = spark, table
        self.retry_config = retry_config

    def _find(self, batch_id, source):
        rows = (self.spark.table(self.table)
                .where((F.col("id") == batch_id) & (F.col("source") == source))
                .limit(2).collect())
        if len(rows) > 1:
            raise ValueError(f"Duplicate lock rows for {source}/{batch_id}")
        return rows[0] if rows else None

    def _get(self, batch_id, source):
        row = self._find(batch_id, source)
        if row is None:
            raise ValueError(f"Missing lock row for {source}/{batch_id}")
        return row

    def _claim_new(self, batch, owner):
        # ID 0 is a permanent guard row. Updating it and inserting the new
        # owned row in ONE Delta transaction serializes first-time claims.
        # A MERGE that only inserts missing IDs is not a uniqueness constraint.
        self.spark.sql(f"""
            MERGE INTO {self.table} t
            USING (
                SELECT CAST(0 AS BIGINT) AS id, '__guard__' AS source
                UNION ALL
                SELECT CAST(:id AS BIGINT) AS id, :source AS source
            ) s
            ON t.id = s.id AND t.source = s.source
            WHEN MATCHED AND s.id = 0 AND s.source = '__guard__' THEN
                UPDATE SET generation = t.generation + 1
            WHEN NOT MATCHED AND s.id <> 0 THEN
                INSERT (id, source, generation, owner, run_id, claimed_at)
                VALUES (s.id, s.source, 1, :owner, :run_id, current_timestamp())
        """, args={"id": batch.id, "source": batch.source, "owner": owner,
                   "run_id": batch.run_id}).collect()

    def claim(self, batch):
        # The setup DDL creates this single guard row, never per-ID seeds.
        guard = self._get(0, "__guard__")
        if guard.owner is not None or guard.generation is None:
            raise RuntimeError("Invalid registration guard")
        original = self._find(batch.id, batch.source)
        if original is not None and original.owner is not None:
            raise BatchBusyError(f"Batch {batch.source}/{batch.id} is already running")
        owner = str(uuid4())

        def claim_once():
            current = self._find(batch.id, batch.source)
            if current is not None and current.owner == owner and current.run_id == batch.run_id:
                return owner

            if original is None:
                # Another job registered the ID since our first observation.
                # Reject even if that job already finished.
                if current is not None:
                    raise BatchBusyError(f"Batch {batch.source}/{batch.id} was claimed by another job")
                self._claim_new(batch, owner)
            else:
                if (current is None or current.owner is not None
                        or current.generation != original.generation):
                    raise BatchBusyError(f"Batch {batch.source}/{batch.id} was claimed by another job")
                DeltaTable.forName(self.spark, self.table).update(
                    condition=(F.col("id") == batch.id)
                              & (F.col("source") == batch.source)
                              & F.col("owner").isNull()
                              & (F.col("generation") == original.generation),
                    set={"owner": F.lit(owner), "run_id": F.lit(batch.run_id),
                         "generation": F.col("generation") + 1,
                         "claimed_at": F.current_timestamp()})

            latest = self._get(batch.id, batch.source)
            if latest.owner != owner or latest.run_id != batch.run_id:
                raise BatchBusyError(f"Batch {batch.source}/{batch.id} was claimed by another job")
            return owner

        return retry(claim_once, self.retry_config, "claim lock")

    def verify(self, batch, owner):
        row = self._get(batch.id, batch.source)
        if row.owner != owner or row.run_id != batch.run_id:
            raise BatchBusyError("Lock ownership lost")

    def release(self, batch, owner):
        def release_once():
            DeltaTable.forName(self.spark, self.table).update(
                condition=(F.col("id") == batch.id)
                              & (F.col("source") == batch.source)
                          & (F.col("owner") == owner)
                          & (F.col("run_id") == batch.run_id),
                set={"owner": F.lit(None).cast("string"),
                     "run_id": F.lit(None).cast("string"),
                     "claimed_at": F.lit(None).cast("timestamp")})
            if self._get(batch.id, batch.source).owner == owner:
                raise RuntimeError("Lock was not released")
        retry(release_once, self.retry_config, "release lock")
