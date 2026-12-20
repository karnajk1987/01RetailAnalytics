import re
from src.retry import retry


class ControlCleanup:
    """Restrict target reload operations to the owned source and batch."""

    def __init__(self, spark, retry_config):
        self.spark = spark
        self.retry_config = retry_config

    @staticmethod
    def _scope(target, batch):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", target):
            raise ValueError("Invalid target identifier")
        if batch.id <= 0 or not re.fullmatch(r"[a-z][a-z0-9_-]*", batch.source):
            raise ValueError("Source and positive batch ID are mandatory")
        return "_batch_id = :id AND _source = :source", {
            "id": batch.id, "source": batch.source}

    def has_rows(self, target, batch):
        condition, args = self._scope(target, batch)
        rows = self.spark.sql(
            f"SELECT 1 FROM {target} WHERE {condition} LIMIT 1",
            args=args).collect()
        return bool(rows)

    def delete_bronze_batch(self, target, batch, lock, owner):
        condition, args = self._scope(target, batch)

        def delete():
            lock.verify(batch, owner)
            self.spark.sql(
                f"DELETE FROM {target} WHERE {condition}",
                args=args).collect()

        retry(delete, self.retry_config, "delete existing source/ID")
