from src.models import Batch, Settings
from src.control_metadata import ControlMetadata
from src.batch_lock import BatchLock
from src.retry import RetryConfig
from src.task.task import load


def main(spark, dbutils, id, date, source, file_type, catalog,
         control_schema, bronze_schema, src_file_path):
    batch = Batch.from_widgets(id, date, source)
    settings = Settings.from_widgets(file_type, catalog, control_schema,
                                     bronze_schema, src_file_path)
    retry_config = RetryConfig()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.timestampType", "TIMESTAMP_LTZ")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")
    metadata = ControlMetadata(spark, settings.control("table_metadata"),
                               retry_config)
    lock = BatchLock(spark, settings.control("batch_lock"), retry_config)
    return load(spark, dbutils, batch, settings, metadata, lock, retry_config)
