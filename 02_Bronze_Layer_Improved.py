# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
SOURCE_PATH = "/Volumes/presales_agent/presales_agent/presales_agent/"

TARGET_PATH = "/Volumes/agent-presales/presales_agent/presales/"

spark.sql("""
CREATE VOLUME IF NOT EXISTS
`agent-presales`.`presales_agent`.`presales`
""")

required_files = [
    "client_requirements.csv",
    "company_services.csv",
    "project_history.csv",
    "case_studies.csv",
    "technology_capabilities.csv",
    "solution_templates.csv"
]

source_files = {
    f.name: f.size
    for f in dbutils.fs.ls(SOURCE_PATH)
    if not f.isDir()
}

target_files = {
    f.name: f.size
    for f in dbutils.fs.ls(TARGET_PATH)
    if not f.isDir()
}

for file in required_files:
    if source_files.get(file, 0) == 0:
        raise RuntimeError(f"Missing or empty source: {file}")

    if file not in target_files:
        copied = dbutils.fs.cp(
            SOURCE_PATH + file,
            TARGET_PATH + file
        )
        if not copied:
            raise RuntimeError(f"Copy failed: {file}")

        print("COPIED:", file)
    else:
        print("ALREADY EXISTS:", file)

print("DATASET MIGRATION COMPLETED")

# COMMAND ----------

display(dbutils.fs.ls(TARGET_PATH))

available = {
    f.name: f.size
    for f in dbutils.fs.ls(TARGET_PATH)
    if not f.isDir()
}

missing = [
    f for f in required_files
    if available.get(f, 0) == 0
]

assert not missing, f"Missing or empty files: {missing}"

print("ALL SIX DATASETS VALIDATED")

# COMMAND ----------

import json
config = json.loads(dbutils.fs.head('/Volumes/agent-presales/application/configuration/project_config.json', 65536))
assert (config['catalog'], config['schema'], config['volume']) == ('agent-presales','presales_agent','presales'), 'Configuration mismatch; review original notebook references.'
# Existing downstream notebooks require complete single-batch snapshots.
# Set True only after reviewing existing derived tables and backing up if needed.
ALLOW_SNAPSHOT_REBUILD = False
files = {f.name:f.size for f in dbutils.fs.ls(config['base_path']) if not f.isDir()}
missing = [f for f in config['expected_files'] if not files.get(f,0)]
assert not missing, f'Missing or empty source CSVs: {missing}'


# COMMAND ----------

# ==========================================
# CELL 1: PROJECT CONFIGURATION
# ==========================================

PROJECT_NAME = "DataPattern AI Pre-Sales Agent"

CATALOG = "agent-presales"
SCHEMA = "presales_agent"
VOLUME = "presales"

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/"

TARGET_SCHEMA = f"`{CATALOG}`.`{SCHEMA}`"

DATASETS = {
    "client_requirements": "client_requirements.csv",
    "company_services": "company_services.csv",
    "project_history": "project_history.csv",
    "case_studies": "case_studies.csv",
    "technology_capabilities": "technology_capabilities.csv",
    "solution_templates": "solution_templates.csv"
}

EXPECTED_COUNTS = {
    "client_requirements": 20,
    "company_services": 10,
    "project_history": 100,
    "case_studies": 15,
    "technology_capabilities": 15,
    "solution_templates": 15
}

EXPECTED_COLUMNS = {
    "client_requirements": 8,
    "company_services": 6,
    "project_history": 17,
    "case_studies": 7,
    "technology_capabilities": 6,
    "solution_templates": 6
}

PRIMARY_KEYS = {
    "client_requirements": "requirement_id",
    "company_services": "service_id",
    "project_history": "project_id",
    "case_studies": "case_id",
    "technology_capabilities": "technology_id",
    "solution_templates": "template_id"
}

BRONZE_TABLES = {
    name: f"{TARGET_SCHEMA}.`bronze_{name}`"
    for name in DATASETS
}

AUDIT_TABLE = f"{TARGET_SCHEMA}.`bronze_ingestion_audit`"

print("=" * 60)
print(PROJECT_NAME)
print("NOTEBOOK 03 - BRONZE LAYER")
print("=" * 60)

print("Catalog:", CATALOG)
print("Schema:", SCHEMA)
print("Volume:", VOLUME)
print("Source Path:", BASE_PATH)
print("Total Datasets:", len(DATASETS))
print("Expected Records:", sum(EXPECTED_COUNTS.values()))

print("\nConfiguration completed.")

# COMMAND ----------

# ==========================================
# CELL 2: LIBRARIES AND BATCH CONFIGURATION
# ==========================================

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

BRONZE_BATCH_ID = str(uuid.uuid4())

BRONZE_TIMESTAMP = datetime.now(timezone.utc)

METADATA_COLUMNS = [
    "_source_file",
    "_source_path",
    "_ingestion_timestamp",
    "_batch_id",
    "_dataset_name"
]

raw_dataframes = {}
bronze_dataframes = {}
persisted_dataframes = {}

spark.conf.set("spark.sql.session.timeZone", "UTC")

print("Spark Version:", spark.version)
print("Bronze Batch ID:", BRONZE_BATCH_ID)
print("Ingestion Timestamp:", BRONZE_TIMESTAMP.isoformat())
print("Metadata Columns:", len(METADATA_COLUMNS))

print("\nBatch configuration completed.")

# COMMAND ----------

# ==========================================
# CELL 3: SOURCE FILE AVAILABILITY
# ==========================================

available_files = {
    file.name: file
    for file in dbutils.fs.ls(BASE_PATH)
}

source_report = []

for name, filename in DATASETS.items():

    file_info = available_files.get(filename)

    exists = file_info is not None

    file_size = file_info.size if exists else 0

    passed = exists and file_size > 0

    source_report.append({
        "dataset": name,
        "filename": filename,
        "file_exists": exists,
        "file_size_bytes": file_size,
        "status": "PASS" if passed else "FAIL"
    })

source_report_df = spark.createDataFrame(source_report)

display(source_report_df)

assert all(
    item["status"] == "PASS"
    for item in source_report
), "One or more source files are missing or empty."

print("All six source files are available.")

# COMMAND ----------

# ==========================================
# CELL 4: DELTA LAKE CAPABILITY VALIDATION
# ==========================================

import uuid

probe_name = f"_delta_probe_{uuid.uuid4().hex}"

TEST_TABLE = f"{TARGET_SCHEMA}.`{probe_name}`"

DELTA_LAKE_STATUS = "UNVERIFIED"

try:

    test_df = spark.createDataFrame(
        [(1, "Delta Lake Test")],
        ["test_id", "description"]
    )

    # Create and write Delta test table

    (
        test_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(TEST_TABLE)
    )

    print("Delta Table Creation: PASS")
    print("Delta Write Operation: PASS")

    # Read Delta table

    result = spark.table(TEST_TABLE)

    test_count = result.count()

    assert test_count == 1, "Record count mismatch."

    print("Delta Read Operation: PASS")

    # Verify table format

    table_details = spark.sql(
        f"DESCRIBE DETAIL {TEST_TABLE}"
    ).first()

    table_format = table_details["format"]

    assert table_format.lower() == "delta", \
        "Table format is not Delta."

    print("Delta Format:", table_format)
    print("Record Count:", test_count)

    DELTA_LAKE_STATUS = "PASS"

except Exception as e:

    DELTA_LAKE_STATUS = "FAIL"

    print("Delta Lake Validation Failed.")
    print(str(e))

    raise

finally:

    spark.sql(
        f"DROP TABLE IF EXISTS {TEST_TABLE}"
    )

    print("Test Table Cleanup: COMPLETED")

print("\n" + "=" * 60)

print("Delta Lake Status:", DELTA_LAKE_STATUS)

if DELTA_LAKE_STATUS == "PASS":

    print("READY FOR CELL 5 - RAW DATA LOADING")

print("=" * 60)

# COMMAND ----------

# ==========================================
# CELL 5: LOAD RAW DATASETS
# ==========================================

raw_dataframes = {}
raw_load_report = []

for name, filename in DATASETS.items():

    file_path = BASE_PATH + filename

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .load(file_path)
    )

    raw_dataframes[name] = df

    record_count = df.count()

    column_count = len(df.columns)

    passed = (
        record_count == EXPECTED_COUNTS[name]
        and column_count == EXPECTED_COLUMNS[name]
    )

    raw_load_report.append({
        "dataset": name,
        "records": record_count,
        "columns": column_count,
        "expected_records": EXPECTED_COUNTS[name],
        "expected_columns": EXPECTED_COLUMNS[name],
        "status": "PASS" if passed else "FAIL"
    })

raw_load_df = spark.createDataFrame(raw_load_report)

display(raw_load_df)

assert all(
    item["status"] == "PASS"
    for item in raw_load_report
), "Raw dataset validation failed."

print("Total Datasets Loaded:", len(raw_dataframes))

print("Total Records:", sum(
    item["records"] for item in raw_load_report
))

print("Raw data loading completed.")

# COMMAND ----------

# ==========================================
# CELL 6: ADD BRONZE METADATA
# ==========================================

bronze_dataframes = {}

for name, df in raw_dataframes.items():

    conflicting_columns = (
        set(df.columns) & set(METADATA_COLUMNS)
    )

    assert not conflicting_columns, \
        f"Metadata column conflict: {conflicting_columns}"

    bronze_df = (
        df
        .withColumn(
            "_source_file",
            F.lit(DATASETS[name])
        )
        .withColumn(
            "_source_path",
            F.lit(BASE_PATH + DATASETS[name])
        )
        .withColumn(
            "_ingestion_timestamp",
            F.lit(BRONZE_TIMESTAMP).cast("timestamp")
        )
        .withColumn(
            "_batch_id",
            F.lit(BRONZE_BATCH_ID)
        )
        .withColumn(
            "_dataset_name",
            F.lit(name)
        )
    )

    bronze_dataframes[name] = bronze_df

    print(
        name,
        "| Columns:",
        len(bronze_df.columns)
    )

print("\nMetadata added successfully.")

display(
    bronze_dataframes["project_history"].limit(5)
)

# COMMAND ----------

# ==========================================
# CELL 7: PRE-WRITE VALIDATION
# ==========================================

prewrite_report = []

for name, bronze_df in bronze_dataframes.items():

    raw_df = raw_dataframes[name]

    source_count = raw_df.count()

    bronze_count = bronze_df.count()

    expected_columns = len(raw_df.columns) + 5

    actual_columns = len(bronze_df.columns)

    schema_preserved = (
        raw_df.schema ==
        bronze_df.select(*raw_df.columns).schema
    )

    metadata_available = all(
        column in bronze_df.columns
        for column in METADATA_COLUMNS
    )

    passed = (
        source_count == bronze_count
        and expected_columns == actual_columns
        and schema_preserved
        and metadata_available
    )

    prewrite_report.append({
        "dataset": name,
        "source_records": source_count,
        "bronze_records": bronze_count,
        "expected_columns": expected_columns,
        "actual_columns": actual_columns,
        "schema_preserved": schema_preserved,
        "metadata_available": metadata_available,
        "status": "PASS" if passed else "FAIL"
    })

display(spark.createDataFrame(prewrite_report))

assert len(prewrite_report) == 6

assert all(
    item["status"] == "PASS"
    for item in prewrite_report
), "Pre-write validation failed."

print("All pre-write validation checks passed.")

print("READY FOR DELTA TABLE CREATION")

# COMMAND ----------

display(spark.sql("""
SELECT COUNT(*) AS total_records
FROM `agent-presales`.`presales_agent`.`bronze_solution_templates`
"""))

# COMMAND ----------

display(spark.sql("""
SHOW TABLES IN `agent-presales`.`presales_agent`
LIKE 'bronze_*'
"""))

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS
`agent-presales`.`presales_agent`.`backup_bronze_solution_templates`
AS SELECT *
FROM `agent-presales`.`presales_agent`.`bronze_solution_templates`
""")

print("Backup completed")

# COMMAND ----------

ALLOW_SNAPSHOT_REBUILD = True

print("ALLOW_SNAPSHOT_REBUILD:", ALLOW_SNAPSHOT_REBUILD)

assert ALLOW_SNAPSHOT_REBUILD is True

print("Snapshot rebuild enabled successfully")

# COMMAND ----------

existing_targets = [t for t in BRONZE_TABLES.values() if spark.catalog.tableExists(t)]
assert ALLOW_SNAPSHOT_REBUILD or not existing_targets, f'Existing derived tables found: {existing_targets}. Review before enabling snapshot rebuild.'
for name, df in raw_dataframes.items():
    pk = PRIMARY_KEYS[name]
    assert pk in df.columns, f'{name}: missing primary key'
    assert df.filter(F.col(pk).isNull() | (F.trim(F.col(pk)) == '')).count() == 0, f'{name}: invalid keys'
    assert df.groupBy(pk).count().filter(F.col('count') > 1).count() == 0, f'{name}: duplicate keys'

# ==========================================
# CELL 8: CREATE BRONZE DELTA TABLES
# ==========================================

assert DELTA_LAKE_STATUS == "PASS"

assert all(
    item["status"] == "PASS"
    for item in prewrite_report
)

write_report = []

for name, df in bronze_dataframes.items():

    table_name = BRONZE_TABLES[name]

    try:

        (
            df.write
            .format("delta")
            .mode("overwrite" if ALLOW_SNAPSHOT_REBUILD else "errorifexists")
            .saveAsTable(table_name)
        )

        write_report.append({
            "dataset": name,
            "table_name": table_name,
            "status": "PASS",
            "details": "Delta table written successfully"
        })

        print("CREATED:", table_name)

    except Exception as e:

        write_report.append({
            "dataset": name,
            "table_name": table_name,
            "status": "FAIL",
            "details": str(e)
        })

        print("FAILED:", table_name)
        print(str(e))

display(spark.createDataFrame(write_report))

assert len(write_report) == 6

assert all(
    item["status"] == "PASS"
    for item in write_report
), "One or more Bronze table writes failed."

print("\nAll six Bronze Delta tables created successfully.")

# COMMAND ----------

# ==========================================
# CELL 9: BRONZE TABLE AVAILABILITY
# ==========================================

persisted_dataframes = {}

table_availability_report = []

for name, table_name in BRONZE_TABLES.items():

    exists = spark.catalog.tableExists(table_name)

    if exists:

        persisted_dataframes[name] = spark.table(
            table_name
        )

    table_availability_report.append({
        "dataset": name,
        "table_name": table_name,
        "table_exists": exists,
        "status": "PASS" if exists else "FAIL"
    })

display(
    spark.createDataFrame(table_availability_report)
)

assert len(persisted_dataframes) == 6, \
    "One or more Bronze tables are missing."

display(
    spark.sql(f"SHOW TABLES IN {TARGET_SCHEMA}")
)

print("Available Bronze Tables:", len(persisted_dataframes))

print("Bronze table availability validation completed.")

# COMMAND ----------

# ==========================================
# CELL 10: RECORD RECONCILIATION
# ==========================================

reconciliation_report = []

for name, persisted_df in persisted_dataframes.items():

    raw_df = raw_dataframes[name]

    source_count = raw_df.count()

    delta_count = persisted_df.count()

    delta_source_columns = persisted_df.select(
        *raw_df.columns
    )

    missing_records = raw_df.exceptAll(
        delta_source_columns
    ).count()

    extra_records = delta_source_columns.exceptAll(
        raw_df
    ).count()

    passed = (
        source_count == delta_count
        and delta_count == EXPECTED_COUNTS[name]
        and missing_records == 0
        and extra_records == 0
    )

    reconciliation_report.append({
        "dataset": name,
        "source_records": source_count,
        "delta_records": delta_count,
        "record_difference": delta_count - source_count,
        "missing_records": missing_records,
        "extra_records": extra_records,
        "status": "PASS" if passed else "FAIL"
    })

display(
    spark.createDataFrame(reconciliation_report)
)

print("Total Source Records:", sum(
    item["source_records"]
    for item in reconciliation_report
))

print("Total Bronze Records:", sum(
    item["delta_records"]
    for item in reconciliation_report
))

assert all(
    item["status"] == "PASS"
    for item in reconciliation_report
), "Bronze record reconciliation failed."

print("Record reconciliation completed.")

# COMMAND ----------

# ==========================================
# CELL 11: SCHEMA PRESERVATION VALIDATION
# ==========================================

schema_validation_report = []

for name, persisted_df in persisted_dataframes.items():

    raw_df = raw_dataframes[name]

    original_schema = [
        (field.name, field.dataType.simpleString())
        for field in raw_df.schema.fields
    ]

    persisted_schema = [
        (field.name, field.dataType.simpleString())
        for field in persisted_df.select(
            *raw_df.columns
        ).schema.fields
    ]

    schema_preserved = (
        original_schema == persisted_schema
    )

    expected_columns = len(raw_df.columns) + 5

    actual_columns = len(persisted_df.columns)

    column_order_preserved = (
        persisted_df.columns ==
        raw_df.columns + METADATA_COLUMNS
    )

    passed = (
        schema_preserved
        and expected_columns == actual_columns
        and column_order_preserved
    )

    schema_validation_report.append({
        "dataset": name,
        "original_columns": len(raw_df.columns),
        "expected_columns": expected_columns,
        "actual_columns": actual_columns,
        "schema_preserved": schema_preserved,
        "column_order_preserved": column_order_preserved,
        "status": "PASS" if passed else "FAIL"
    })

display(
    spark.createDataFrame(schema_validation_report)
)

assert all(
    item["status"] == "PASS"
    for item in schema_validation_report
), "Bronze schema validation failed."

print("Schema preservation validation completed.")

# COMMAND ----------

# ==========================================
# CELL 12: METADATA INTEGRITY VALIDATION
# ==========================================

metadata_validation_report = []

for name, df in persisted_dataframes.items():

    invalid_condition = F.lit(False)

    for column in METADATA_COLUMNS:

        invalid_condition = (
            invalid_condition
            | F.col(column).isNull()
            | (
                F.trim(
                    F.col(column).cast("string")
                ) == ""
            )
        )

    invalid_condition = (
        invalid_condition
        | (F.col("_batch_id") != BRONZE_BATCH_ID)
        | (F.col("_dataset_name") != name)
        | (F.col("_source_file") != DATASETS[name])
        | (
            F.col("_source_path") !=
            BASE_PATH + DATASETS[name]
        )
        | (
            F.col("_ingestion_timestamp") !=
            F.lit(BRONZE_TIMESTAMP).cast("timestamp")
        )
    )

    invalid_records = df.filter(
        invalid_condition
    ).count()

    batch_count = df.select(
        "_batch_id"
    ).distinct().count()

    passed = (
        invalid_records == 0
        and batch_count == 1
    )

    metadata_validation_report.append({
        "dataset": name,
        "invalid_metadata_records": invalid_records,
        "distinct_batches": batch_count,
        "status": "PASS" if passed else "FAIL"
    })

display(
    spark.createDataFrame(metadata_validation_report)
)

assert all(
    item["status"] == "PASS"
    for item in metadata_validation_report
), "Bronze metadata validation failed."

print("Metadata integrity validation completed.")

# COMMAND ----------

# ==========================================
# CELL 13: PRIMARY KEY AND DUPLICATE CHECK
# ==========================================

key_validation_report = []

for name, df in persisted_dataframes.items():

    primary_key = PRIMARY_KEYS[name]

    total_records = df.count()

    source_columns = raw_dataframes[name].columns

    duplicate_records = (
        total_records -
        df.select(*source_columns).distinct().count()
    )

    invalid_keys = df.filter(
        F.col(primary_key).isNull()
        | (F.trim(F.col(primary_key)) == "")
    ).count()

    duplicate_keys = (
        df.groupBy(primary_key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    passed = (
        duplicate_records == 0
        and invalid_keys == 0
        and duplicate_keys == 0
    )

    key_validation_report.append({
        "dataset": name,
        "primary_key": primary_key,
        "total_records": total_records,
        "duplicate_records": duplicate_records,
        "invalid_keys": invalid_keys,
        "duplicate_key_groups": duplicate_keys,
        "status": "PASS" if passed else "FAIL"
    })

display(
    spark.createDataFrame(key_validation_report)
)

assert all(
    item["status"] == "PASS"
    for item in key_validation_report
), "Bronze primary key validation failed."

print("Primary key and duplicate validation completed.")

# COMMAND ----------

# ==========================================
# CELL 14: DELTA TABLE DETAILS AND HISTORY
# ==========================================

delta_details_report = []

for name, table_name in BRONZE_TABLES.items():

    details = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first().asDict()

    history = spark.sql(
        f"DESCRIBE HISTORY {table_name} LIMIT 1"
    ).first().asDict()

    table_format = details["format"]

    passed = table_format.lower() == "delta"

    delta_details_report.append({
        "dataset": name,
        "table_name": table_name,
        "format": table_format,
        "num_files": details["numFiles"],
        "size_bytes": details["sizeInBytes"],
        "table_location": details["location"],
        "latest_version": history["version"],
        "latest_operation": history["operation"],
        "status": "PASS" if passed else "FAIL"
    })

display(
    spark.createDataFrame(delta_details_report)
)

assert all(
    item["status"] == "PASS"
    for item in delta_details_report
), "Non-Delta table detected."

print("All six tables use Delta Lake format.")

print("\nPROJECT HISTORY TABLE TRANSACTIONS")

display(
    spark.sql(
        f"DESCRIBE HISTORY "
        f"{BRONZE_TABLES['project_history']}"
    )
)

# COMMAND ----------

# ==========================================
# CELL 18: BRONZE TABLE VALIDATION
# ==========================================

TARGET_SCHEMA = "`agent-presales`.`presales_agent`"

expected_counts = {
    "client_requirements": 20,
    "company_services": 10,
    "project_history": 100,
    "case_studies": 15,
    "technology_capabilities": 15,
    "solution_templates": 15
}

bronze_check_report = []

for dataset, expected_count in expected_counts.items():

    table_name = f"{TARGET_SCHEMA}.bronze_{dataset}"

    try:

        actual_count = spark.table(table_name).count()

        table_format = spark.sql(
            f"DESCRIBE DETAIL {table_name}"
        ).first()["format"]

        status = (
            "PASS"
            if actual_count == expected_count
            and table_format.lower() == "delta"
            else "FAIL"
        )

        details = "Table verified"

    except Exception as e:

        actual_count = -1
        table_format = "UNKNOWN"
        status = "FAIL"
        details = str(e)[:300]

    bronze_check_report.append({
        "dataset": dataset,
        "expected_records": expected_count,
        "actual_records": actual_count,
        "table_format": table_format,
        "status": status,
        "details": details
    })

display(spark.createDataFrame(bronze_check_report))

passed = sum(
    row["status"] == "PASS"
    for row in bronze_check_report
)

print("=" * 60)
print("BRONZE TABLE VALIDATION")
print("=" * 60)

print("Total Tables:", len(expected_counts))
print("Passed Tables:", passed)
print("Failed Tables:", len(expected_counts) - passed)

print("Total Expected Records:", sum(expected_counts.values()))

print(
    "Total Verified Records:",
    sum(
        row["actual_records"]
        for row in bronze_check_report
        if row["status"] == "PASS"
    )
)

print(
    "STATUS:",
    "PASS" if passed == 6 else "BLOCKED"
)

# COMMAND ----------

# ==========================================
# CELL 20: CREATE BRONZE AUDIT DATAFRAME
# ==========================================

from pyspark.sql import functions as F

AUDIT_TABLE = (
    "`agent-presales`.`presales_agent`."
    "`bronze_ingestion_audit`"
)

audit_records = []

source_lookup = {
    item["dataset"]: item
    for item in source_report
}

for item in raw_load_report:

    dataset = item["dataset"]
    source = source_lookup[dataset]

    table_name = (
        f"`agent-presales`.`presales_agent`."
        f"`bronze_{dataset}`"
    )

    actual_records = spark.table(table_name).count()

    table_format = (
        spark.sql(f"DESCRIBE DETAIL {table_name}")
        .select("format")
        .first()["format"]
    )

    status = (
        "PASS"
        if actual_records == item["expected_records"]
        and actual_records == item["records"]
        and item["status"] == "PASS"
        and source["status"] == "PASS"
        and source["file_exists"]
        and table_format == "delta"
        else "FAIL"
    )

    audit_records.append({
        "batch_id": BRONZE_BATCH_ID,
        "dataset": dataset,
        "source_file": source["filename"],
        "source_file_size_bytes": source["file_size_bytes"],
        "bronze_table": table_name,
        "expected_records": item["expected_records"],
        "actual_records": actual_records,
        "source_columns": item["columns"],
        "table_format": table_format,
        "status": status
    })

audit_df = spark.createDataFrame(audit_records)

audit_df = audit_df.withColumn(
    "audit_timestamp",
    F.current_timestamp()
)

display(audit_df)

print("=" * 60)
print("BRONZE AUDIT DATAFRAME")
print("=" * 60)

print("Total Audit Records:", audit_df.count())

print(
    "Passed Records:",
    audit_df.filter(F.col("status") == "PASS").count()
)

print(
    "Failed Records:",
    audit_df.filter(F.col("status") == "FAIL").count()
)

# COMMAND ----------

# ==========================================
# CELL 21: SAVE BRONZE INGESTION AUDIT
# ==========================================

assert audit_df.count() == 6, "Missing audit records"

assert audit_df.filter(
    F.col("status") != "PASS"
).count() == 0, "Audit validation failed"

# Create the audit table if it does not exist

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
    batch_id STRING,
    dataset STRING,
    source_file STRING,
    source_file_size_bytes BIGINT,
    bronze_table STRING,
    expected_records BIGINT,
    actual_records BIGINT,
    source_columns BIGINT,
    table_format STRING,
    status STRING,
    audit_timestamp TIMESTAMP
)
USING DELTA
""")

audit_df.createOrReplaceTempView(
    "bronze_audit_staging"
)

# Prevent duplicate audit records when rerunning

spark.sql(f"""
MERGE INTO {AUDIT_TABLE} AS target
USING bronze_audit_staging AS source
ON target.batch_id = source.batch_id
AND target.dataset = source.dataset

WHEN MATCHED THEN UPDATE SET *

WHEN NOT MATCHED THEN INSERT *
""")

print("=" * 60)
print("BRONZE AUDIT TABLE CREATED")
print("=" * 60)

print("Table:", AUDIT_TABLE)
print("Format: DELTA")
print("STATUS: PASS")

display(spark.table(AUDIT_TABLE))

# COMMAND ----------

# ==========================================
# CELL 22: FINAL BRONZE AUDIT VALIDATION
# ==========================================

current_audit = spark.table(AUDIT_TABLE).filter(
    F.col("batch_id") == BRONZE_BATCH_ID
)

total_audits = current_audit.count()

passed_audits = current_audit.filter(
    F.col("status") == "PASS"
).count()

failed_audits = total_audits - passed_audits

verified_records = current_audit.agg(
    F.sum("actual_records")
).first()[0]

unique_datasets = current_audit.select(
    "dataset"
).distinct().count()

display(current_audit)

print("=" * 60)
print("DATAPATTERN AI PRE-SALES AGENT")
print("FINAL BRONZE AUDIT VALIDATION")
print("=" * 60)

print("Audit Records:", total_audits)
print("Unique Datasets:", unique_datasets)
print("Passed Audits:", passed_audits)
print("Failed Audits:", failed_audits)
print("Verified Records:", verified_records)

bronze_ready = (
    total_audits == 6
    and unique_datasets == 6
    and failed_audits == 0
    and verified_records == 175
)

if bronze_ready:

    NOTEBOOK_03_STATUS = "COMPLETED"

    print("\nDelta Lake: VERIFIED")
    print("Audit Persistence: VERIFIED")
    print("STATUS:", NOTEBOOK_03_STATUS)
    print("READY FOR NOTEBOOK 04 - SILVER LAYER")

else:

    NOTEBOOK_03_STATUS = "BLOCKED"

    print("\nSTATUS:", NOTEBOOK_03_STATUS)

assert bronze_ready, "Bronze validation blocked"

# COMMAND ----------

print("PHASE 3 BRONZE VALIDATED")
