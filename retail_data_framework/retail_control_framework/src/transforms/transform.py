from pyspark.sql import functions as F, Window

def transform(df, fields, batch):
    names = [field.name for field in fields]
    for field in fields:
        value = F.trim(F.col(field.name))
        df = df.withColumn(field.name,
                           F.when(value != "", value))
    # Validate the raw strings before replacing them with typed values.
    invalid = F.lit(False)
    patterns = {"date": r"^\d{4}-\d{2}-\d{2}$",
                "timestamp": r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$",
                "bigint": r"^[+-]?\d+$"}
    for field in fields:
        value = F.col(field.name)
        if field.required:
            invalid = invalid | value.isNull()
        if field.dtype != "string":
            typed = F.expr(f"try_cast(`{field.name}` as {field.dtype})")
            invalid = invalid | (value.isNotNull()
                                 & (~value.rlike(patterns[field.dtype]) | typed.isNull()))
    if df.where(invalid).limit(1).count():
        raise ValueError("Invalid value or missing required field")
    for field in fields:
        if field.dtype != "string":
            df = df.withColumn(field.name, F.col(field.name).cast(field.dtype))

    window = Window.partitionBy(*names).orderBy("_source_file", "_source_row")
    return (df.withColumn("_rn", F.row_number().over(window))
            .where(F.col("_rn") == 1).drop("_rn")
            .withColumn("_batch_id", F.lit(batch.id).cast("long"))
            .withColumn("_batch_date", F.lit(batch.date))
            .withColumn("_source", F.lit(batch.source))
            .withColumn("_run_id", F.lit(batch.run_id))
            .withColumn("_ingested_at", F.current_timestamp()))
