from pyspark.sql import functions as F
from src.models import LoadType, choose_load
from src.retry import retry
from src.control_cleanup import ControlCleanup

def validate_data(spark, df, config):
    target = spark.table(config.target)
    if {f.name: f.dataType for f in df.schema} != {
        f.name: f.dataType for f in target.schema
    }:
        raise ValueError("Target schema does not match validated data")
    for field in target.schema:
        if not field.nullable and df.where(F.col(field.name).isNull()).limit(1).count():
            raise ValueError(f"Required target column is null: {field.name}")
    if df.where(F.col("_batch_id").isNull() |
                (F.col("_batch_id") != config.id) | F.col("_source").isNull() |
                (F.col("_source") != config.source)).limit(1).count():
        raise ValueError("Validated data contains another source or batch ID")

def write_bronze(spark, df, config, batch, lock, owner, retry_config):
    if (config.id, config.source) != (batch.id, batch.source):
        raise ValueError("Source/ID does not match target configuration")
    cleanup = ControlCleanup(spark, retry_config)
    exists = cleanup.has_rows(config.target, batch)
    load_type = choose_load(config.loaded, exists)

    if load_type == LoadType.RELOAD:
        cleanup.delete_bronze_batch(config.target, batch, lock, owner)

    def append():
        lock.verify(batch, owner)
        (df.write.format("delta").mode("append")
         .option("txnAppId", f"{owner}:{config.table_name}")
         .option("txnVersion", 1)
         .saveAsTable(config.target))

    # Retry APPEND alone. Never repeat DELETE after APPEND may have committed.
    retry(append, retry_config, "append batch")
    return load_type
