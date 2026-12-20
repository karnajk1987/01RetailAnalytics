-- One-time DDL deployment. Stop ingestion during setup.
-- Existing legacy control tables must be migrated before using V5.
CREATE CATALOG IF NOT EXISTS retail;
CREATE SCHEMA IF NOT EXISTS retail.control;
CREATE SCHEMA IF NOT EXISTS retail.pos_bronze;

CREATE TABLE IF NOT EXISTS retail.control.table_metadata (
    id BIGINT NOT NULL,
    table_name STRING NOT NULL,
    source STRING NOT NULL,
    raw_root STRING NOT NULL,
    target STRING NOT NULL,
    enabled BOOLEAN NOT NULL,
    loaded BOOLEAN NOT NULL,
    status STRING NOT NULL,
    active_owner STRING,
    active_run_id STRING,
    last_run_id STRING,
    last_load_type STRING,
    last_row_count BIGINT,
    last_success_at TIMESTAMP
) USING DELTA
TBLPROPERTIES ('delta.enableDeletionVectors'='true',
               'delta.isolationLevel'='Serializable');

-- The reserved ID 0 is created with the table. No per-ID MERGE is run manually.
-- A new lock is claimed by atomically updating this guard and inserting its ID.
CREATE TABLE IF NOT EXISTS retail.control.batch_lock
USING DELTA
TBLPROPERTIES ('delta.enableDeletionVectors'='true',
               'delta.isolationLevel'='Serializable')
AS SELECT CAST(0 AS BIGINT) AS id,
          CAST('__guard__' AS STRING) AS source,
          CAST(0 AS BIGINT) AS generation,
          CAST(NULL AS STRING) AS owner,
          CAST(NULL AS STRING) AS run_id,
          CAST(NULL AS TIMESTAMP) AS claimed_at;

CREATE TABLE IF NOT EXISTS retail.pos_bronze.customer (
    customer_id STRING NOT NULL,
    first_name STRING NOT NULL,
    last_name STRING NOT NULL,
    email STRING,
    city STRING,
    loyalty_tier STRING,
    loyalty_points BIGINT,
    signup_date DATE NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    _source_file STRING NOT NULL,
    _source_row BIGINT NOT NULL,
    _batch_id BIGINT NOT NULL,
    _batch_date DATE NOT NULL,
    _source STRING NOT NULL,
    _run_id STRING NOT NULL,
    _ingested_at TIMESTAMP NOT NULL
) USING DELTA
TBLPROPERTIES ('delta.enableDeletionVectors'='true',
               'delta.isolationLevel'='Serializable');

