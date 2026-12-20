import csv
import io
from pyspark.sql import functions as F, types as T

MAX_FILE_BYTES = 8 * 1024 * 1024
MAX_FILES = 100

def parse_csv(content, names):
    if len(content) > MAX_FILE_BYTES:
        raise ValueError("CSV exceeds 8 MiB")
    reader = csv.reader(io.StringIO(bytes(content).decode("utf-8-sig"),
                                    newline=""), strict=True)
    if next(reader, None) != list(names):
        raise ValueError("CSV header does not match schema")
    rows = []
    for number, row in enumerate(reader, 2):
        if len(row) != len(names):
            raise ValueError(f"Invalid CSV field count at record {number}")
        rows.append(tuple(row) + (number,))
    if not rows:
        raise ValueError("CSV has no data")
    return rows

def read_csv(spark, dbutils, path, fields):
    files = [f for f in dbutils.fs.ls(path)
             if not f.isDir() and f.name.lower().endswith(".csv")]
    if not files or len(files) > MAX_FILES:
        raise ValueError("Invalid CSV file count")
    if any(f.size <= 0 or f.size > MAX_FILE_BYTES for f in files):
        raise ValueError("Empty or oversized CSV")
    names = tuple(f.name for f in fields)
    schema = T.StructType([T.StructField(n, T.StringType()) for n in names]
                          + [T.StructField("_source_row", T.LongType())])
    parse = F.udf(lambda content: parse_csv(content, names),
                  T.ArrayType(schema))
    return (spark.read.format("binaryFile").load([f.path for f in files])
            .select(F.col("path").alias("_source_file"),
                    F.explode(parse("content")).alias("row"))
            .select("_source_file", "row.*"))
