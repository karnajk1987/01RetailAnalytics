from pyspark import StorageLevel
from src.discovery import discover_tables
from src.schema.schema_registry import get_schema
from src.reader import read_csv
from src.transforms.transform import transform
from src.writer import validate_data, write_bronze
from src.retry import is_conflict


def load(spark, dbutils, batch, settings, metadata, lock, retry_config):
    # One lock covers the source + ID across every discovered table folder.
    owner = lock.claim(batch)
    writing = False
    release = False
    table_name = None
    results = []
    try:
        source_root = settings.source_root(batch.source)
        tables = discover_tables(dbutils, source_root, batch.id)
        for table_name in tables:
            lock.verify(batch, owner)
            config = metadata.get_or_register(
                batch, table_name, source_root, settings.target(table_name))
            fields = get_schema(spark, config.target, table_name)
            raw = data = None
            try:
                raw = read_csv(spark, dbutils, config.raw_path, fields).persist(
                    StorageLevel.MEMORY_AND_DISK)
                data = transform(raw, fields, batch).persist(StorageLevel.MEMORY_AND_DISK)
                count = data.count()
                if count == 0:
                    raise ValueError("Empty batch; existing Bronze data retained")
                validate_data(spark, data, config)

                lock.verify(batch, owner)
                writing = True
                metadata.start(batch, table_name, owner)
                load_type = write_bronze(spark, data, config, batch, lock,
                                         owner, retry_config)
                lock.verify(batch, owner)
                metadata.complete(batch, table_name, owner, count, load_type)
                writing = False
                result = {"table": config.target, "load_type": load_type.value,
                          "row_count": count}
                results.append(result)
                print(result)
            finally:
                try:
                    if data is not None:
                        data.unpersist()
                finally:
                    if raw is not None:
                        raw.unpersist()
        release = True
        return {"run_id": batch.run_id, "tables": results}
    except Exception as exc:
        if not writing:
            release = True
        elif is_conflict(exc):
            metadata.fail(batch, table_name, owner)
            release = True
        # Uncertain target/metadata write: retain lock to protect data.
        raise
    finally:
        if release:
            lock.release(batch, owner)
        else:
            print(f"Lock retained for administrator review: source {batch.source}, ID {batch.id}, owner {owner}")
