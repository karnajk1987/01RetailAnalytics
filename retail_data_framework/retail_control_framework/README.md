# Retail Raw-to-Bronze V5 — multi-source, single notebook

All pipelines use notebook_load.ipynb and the same Python modules. Create separate POS, PDI and EDW jobs/pipelines, passing the relevant source and ID. Only the customer schema is registered in the sample. Other sources may have different file layouts or schemas; add their schema/transform handling before onboarding.

## First deployment

Run sql/01_setup.sql once with writers stopped, using Unity Catalog-enabled classic compute (DBR 15.4 LTS or newer). Configure storage access and permissions. Use the common Raw root:
`abfss://uc-metastore@sadbxlakehouse.dfs.core.windows.net/retail/raw/`.

**If V4 control tables already exist**, stop all writers and back up/migrate first. V5 batch_lock requires a source column and the guard row (0, '__guard__'); previous non-guard V4 lock rows belong to POS only if verified. The metadata key is now (source, id, table_name); validate source values, duplicates, inactive ownership and the approved raw_root paths. Reconcile old POS metadata paths with the new raw/pos/ location before rerunning. Existing Bronze _source values must be correct. The setup SQL does not alter existing tables or migrate existing rows. Never delete old control records blindly. New deployments need no per-ID seed.

Upload the sample files preserving the folder hierarchy (POS id=1001 has ten files, 50 rows, 42 distinct records; POS id=1002 has 3 records; optional PDI id=1001 has 3 sample rows for checking same-ID source isolation).

## Pipeline parameters

All three pipelines call the same notebook with the same common Raw root, catalog retail, control_schema control, bronze_schema bronze, file_type CSV, and their own id/date/source. The notebook builds source_root using raw_root + source.

| Pipeline | source | Derived path |
|---|---|---|
| POS | pos | raw/pos/ |
| PDI | pdi | raw/pdi/ |
| EDW | edw | raw/edw/ |

Do not pass raw/pos/ as src_file_path; it is the common root. IDs can be reused in separate sources. Path-safe source identifiers are normalized to lowercase; use approved pipeline configurations and restrict job/storage permissions.

## Runtime flow

notebook_load -> main -> BatchLock.claim (source + ID) -> discovery (source-specific root -> table folders -> ID folder) -> metadata.get_or_register (source + ID + table) -> target DDL schema -> read CSV -> transform/deduplicate -> persist/count/validate -> writer -> ControlCleanup only when reloading -> append -> metadata.complete -> release lock.

The registry obtains actual target types and DDL column order/nullability from Unity Catalog. Exact CSV business column order is enforced; supported STRING, BIGINT, DATE, TIMESTAMP. All targets need the seven lineage columns from the customer DDL. Reader limits 100 files per table/ID, 8 MiB each. No extra notebooks or staging layer. Keep Raw immutable during a run and retained for recovery.

## Source isolation

- Control metadata: source + ID + table name.
- Batch lock: source + ID (across all tables). Same source/ID competing claim fails. Different sources sharing an ID may process concurrently.
- Run ID: ID|date|source. Date is lineage, not part of reload scope.
- Bronze existence and DELETE: WHERE _batch_id = :id AND _source = :source. The cleanup helper verifies ownership before DELETE. Metadata and lock rows are retained; their updates filter source as well. No manual or scheduled cleanup.
- New source/ID: append; existing source/ID: delete and append. Exact duplicates are removed within that source/ID/table only.

The permanent guard row (0, '__guard__') coordinates first-time claims: one MERGE updates that row and inserts the new source/ID lock atomically; the existing lock is claimed with a generation-checked UPDATE. Keep the lock table unpartitioned, Serializable, deletion vectors enabled. New registrations may briefly contend on the guard; Delta conflicts retry with backoff. Never drop the guard or bypass the lock.

Retry defaults: 3 retries, 2-second initial delay, random jitter up to 1 second, 30-second base delay cap. Only recognized transaction conflicts retry. APPEND uses an attempt-specific transaction identity. Do not retry DELETE+APPEND as one operation. A busy batch must not cause a whole-job automatic retry.

## Test source isolation

POS 1001 first load -> 42. PDI 1001 first load -> 3. Rerun POS 1001 -> 42 POS and 3 PDI, total 45. Load POS 1002 -> 3 further rows, total 48. Check sql/02_validate.sql, grouped by _source and _batch_id.

DELETE and APPEND are separate Delta transactions. If APPEND fails, that source/ID can be temporarily absent until rerun. Invalid data fails before target deletion. On unknown write outcomes, retain the lock for administrator review; do not automatically clear a potentially active writer. If one table fails in a multi-table run, earlier successful tables remain committed.

Run python -m unittest discover -s tests -v locally. Actual Spark, ADLS, live concurrency and deployment must be verified on Databricks before production. Test different sources sharing an ID, simultaneous same-source/ID requests, failed schema, interrupted writes, and source-specific reloads.

The below is the folder structure:
notebook_load.ipynb

src/
├── __init__.py
├── main.py
├── models.py
├── discovery.py
├── batch_lock.py
├── control_metadata.py
├── control_cleanup.py
├── reader.py
├── writer.py
├── retry.py
├── schema/
│   ├── __init__.py
│   ├── schema.py
│   └── schema_registry.py
├── task/
│   ├── __init__.py
│   └── task.py
└── transforms/
    ├── __init__.py
    └── transform.py