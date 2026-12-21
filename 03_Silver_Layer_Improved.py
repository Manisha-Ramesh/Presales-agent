# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json
config = json.loads(dbutils.fs.head('/Volumes/agent-presales/application/configuration/project_config.json', 65536))
assert (config['catalog'], config['schema'], config['volume']) == ('agent-presales','presales_agent','presales'), 'Configuration mismatch; review original notebook references.'
# Existing downstream notebooks require complete single-batch snapshots.
# Set True only after reviewing existing derived tables and backing up if needed.
ALLOW_SNAPSHOT_REBUILD = False


# COMMAND ----------

# ==========================================
# CELL 1: PROJECT CONFIGURATION
# ==========================================

PROJECT_NAME = "DataPattern AI Pre-Sales Agent"

CATALOG = "agent-presales"
SCHEMA = "presales_agent"
VOLUME = "presales"

TARGET_SCHEMA = f"`{CATALOG}`.`{SCHEMA}`"

DATASETS = [
    "client_requirements",
    "company_services",
    "project_history",
    "case_studies",
    "technology_capabilities",
    "solution_templates"
]

EXPECTED_COUNTS = {
    "client_requirements": 20,
    "company_services": 10,
    "project_history": 100,
    "case_studies": 15,
    "technology_capabilities": 15,
    "solution_templates": 15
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

SILVER_TABLES = {
    name: f"{TARGET_SCHEMA}.`silver_{name}`"
    for name in DATASETS
}

BRONZE_AUDIT_TABLE = (
    f"{TARGET_SCHEMA}.`bronze_ingestion_audit`"
)

SILVER_AUDIT_TABLE = (
    f"{TARGET_SCHEMA}.`silver_transformation_audit`"
)

METADATA_COLUMNS = [
    "_source_file",
    "_source_path",
    "_ingestion_timestamp",
    "_batch_id",
    "_dataset_name"
]

print("=" * 60)
print(PROJECT_NAME)
print("NOTEBOOK 04 - SILVER LAYER")
print("=" * 60)

print("Catalog:", CATALOG)
print("Schema:", SCHEMA)
print("Datasets:", len(DATASETS))
print("Expected Records:", sum(EXPECTED_COUNTS.values()))

print("\nSTATUS: CONFIGURATION COMPLETED")

# COMMAND ----------

# ==========================================
# CELL 2: LIBRARIES AND BATCH CONFIGURATION
# ==========================================

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from datetime import datetime, timezone

import uuid
import re

SILVER_BATCH_ID = str(uuid.uuid4())

SILVER_TIMESTAMP = datetime.now(timezone.utc)

spark.conf.set("spark.sql.session.timeZone", "UTC")

bronze_dataframes = {}
silver_dataframes = {}
persisted_silver_dataframes = {}

SILVER_METADATA_COLUMNS = [
    "_silver_batch_id",
    "_silver_processed_timestamp"
]

print("Spark Version:", spark.version)
print("Silver Batch ID:", SILVER_BATCH_ID)
print("Processing Timestamp:", SILVER_TIMESTAMP)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 3: BRONZE TABLE AVAILABILITY
# ==========================================

available_tables = {
    row["tableName"]
    for row in spark.sql(
        f"SHOW TABLES IN {TARGET_SCHEMA}"
    ).collect()
}

bronze_availability_report = []

for name in DATASETS:

    table_name = f"bronze_{name}"

    exists = table_name in available_tables

    bronze_availability_report.append({
        "dataset": name,
        "table_name": table_name,
        "exists": exists,
        "status": "PASS" if exists else "FAIL"
    })

display(
    spark.createDataFrame(bronze_availability_report)
)

audit_exists = (
    "bronze_ingestion_audit" in available_tables
)

print("Bronze Audit Table Exists:", audit_exists)

assert all(
    item["exists"]
    for item in bronze_availability_report
), "Missing Bronze tables"

assert audit_exists, "Bronze audit table is missing"

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 4: LOAD BRONZE DATASETS
# ==========================================

bronze_dataframes = {}
bronze_load_report = []

for name, table_name in BRONZE_TABLES.items():

    df = spark.table(table_name)

    bronze_dataframes[name] = df

    actual_count = df.count()

    expected_count = EXPECTED_COUNTS[name]

    bronze_load_report.append({
        "dataset": name,
        "actual_records": actual_count,
        "expected_records": expected_count,
        "columns": len(df.columns),
        "status": (
            "PASS"
            if actual_count == expected_count
            else "FAIL"
        )
    })

display(spark.createDataFrame(bronze_load_report))

assert all(
    item["status"] == "PASS"
    for item in bronze_load_report
), "Bronze record count mismatch"

print(
    "Total Bronze Records:",
    sum(
        item["actual_records"]
        for item in bronze_load_report
    )
)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 5: BRONZE AUDIT VALIDATION
# ==========================================

bronze_batch_ids = set()

for name, df in bronze_dataframes.items():

    batch_rows = (
        df.select("_batch_id")
        .distinct()
        .collect()
    )

    assert len(batch_rows) == 1, (
        f"Multiple Bronze batches in {name}"
    )

    batch_id = batch_rows[0]["_batch_id"]

    assert batch_id is not None

    bronze_batch_ids.add(batch_id)

assert len(bronze_batch_ids) == 1, (
    "Bronze tables belong to different batches"
)

SOURCE_BRONZE_BATCH_ID = next(iter(bronze_batch_ids))

bronze_audit_df = (
    spark.table(BRONZE_AUDIT_TABLE)
    .filter(
        F.col("batch_id") == SOURCE_BRONZE_BATCH_ID
    )
)

audit_rows = bronze_audit_df.collect()

assert len(audit_rows) == 6, (
    "Incorrect Bronze audit count"
)

assert {
    row["dataset"] for row in audit_rows
} == set(DATASETS), "Missing audited datasets"

assert all(
    row["status"] == "PASS"
    and row["actual_records"] == EXPECTED_COUNTS[row["dataset"]]
    for row in audit_rows
), "Bronze audit contains failed or mismatched records"

display(bronze_audit_df)

print("Source Bronze Batch:", SOURCE_BRONZE_BATCH_ID)
print("Bronze Audit Records:", len(audit_rows))

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 6: BRONZE SCHEMA DISCOVERY
# ==========================================

schema_report = []

for name, df in bronze_dataframes.items():

    print("\n" + "=" * 60)
    print("DATASET:", name)
    print("=" * 60)

    df.printSchema()

    for field in df.schema.fields:

        schema_report.append({
            "dataset": name,
            "column_name": field.name,
            "data_type": field.dataType.simpleString(),
            "nullable": field.nullable,
            "is_metadata": field.name in METADATA_COLUMNS
        })

display(spark.createDataFrame(schema_report))

print("\nSchema discovery completed.")

# COMMAND ----------

# ==========================================
# CELL 7: BRONZE METADATA VALIDATION
# ==========================================

metadata_report = []

for name, df in bronze_dataframes.items():

    for column_name in METADATA_COLUMNS:

        exists = column_name in df.columns

        invalid_count = -1

        if exists:

            invalid_count = df.filter(
                F.col(column_name).isNull()
                |
                (
                    F.trim(
                        F.col(column_name).cast("string")
                    ) == ""
                )
            ).count()

        metadata_report.append({
            "dataset": name,
            "metadata_column": column_name,
            "exists": exists,
            "invalid_records": invalid_count,
            "status": (
                "PASS"
                if exists and invalid_count == 0
                else "FAIL"
            )
        })

display(spark.createDataFrame(metadata_report))

assert all(
    item["status"] == "PASS"
    for item in metadata_report
), "Bronze metadata validation failed"

print("Metadata Checks:", len(metadata_report))

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 8: NULL AND EMPTY VALUE ANALYSIS
# ==========================================

def profile_missing_values(dataframes):

    report = []

    for name, df in dataframes.items():

        business_columns = [
            c for c in df.columns
            if not c.startswith("_")
        ]

        expressions = []

        for c in business_columns:

            expressions.extend([
                F.count(
                    F.when(F.col(c).isNull(), 1)
                ).alias(f"{c}__null"),

                F.count(
                    F.when(
                        F.trim(F.col(c).cast("string")) == "",
                        1
                    )
                ).alias(f"{c}__empty")
            ])

        result = df.agg(*expressions).first().asDict()

        for c in business_columns:

            report.append({
                "dataset": name,
                "column_name": c,
                "null_values": result[f"{c}__null"],
                "empty_values": result[f"{c}__empty"]
            })

    return report


bronze_missing_report = profile_missing_values(
    bronze_dataframes
)

display(spark.createDataFrame(bronze_missing_report))

print(
    "Total Null Values:",
    sum(r["null_values"] for r in bronze_missing_report)
)

print(
    "Total Empty Values:",
    sum(r["empty_values"] for r in bronze_missing_report)
)

print("\nMissing value analysis completed.")

# COMMAND ----------

# ==========================================
# CELL 9: COLUMN NAME STANDARDIZATION
# ==========================================

def standardize_column_name(name):

    if name.startswith("_"):
        return name

    name = re.sub(
        r"([a-z0-9])([A-Z])",
        r"\1_\2",
        name
    )

    name = name.strip().lower()

    name = re.sub(r"[^a-z0-9]+", "_", name)

    return name.strip("_")


standardized_dataframes = {}

column_name_report = []

for name, df in bronze_dataframes.items():

    new_columns = [
        standardize_column_name(c)
        for c in df.columns
    ]

    assert len(new_columns) == len(set(new_columns)), (
        f"Column name collision in {name}"
    )

    for old, new in zip(df.columns, new_columns):

        column_name_report.append({
            "dataset": name,
            "original_column": old,
            "standardized_column": new,
            "changed": old != new
        })

    standardized_dataframes[name] = df.toDF(
        *new_columns
    )

display(spark.createDataFrame(column_name_report))

print("\nColumn standardization completed.")

# COMMAND ----------

# ==========================================
# CELL 10: STRING CLEANING
# ==========================================

def clean_string_columns(df):

    for field in df.schema.fields:

        c = field.name

        if c.startswith("_"):
            continue

        if isinstance(field.dataType, StringType):

            cleaned = F.trim(
                F.regexp_replace(
                    F.col(c),
                    r"\s+",
                    " "
                )
            )

            df = df.withColumn(
                c,
                F.when(
                    cleaned == "",
                    F.lit(None).cast("string")
                ).otherwise(cleaned)
            )

    return df


cleaned_dataframes = {
    name: clean_string_columns(df)
    for name, df in standardized_dataframes.items()
}

print("Cleaned Datasets:", len(cleaned_dataframes))

display(
    cleaned_dataframes["client_requirements"].limit(5)
)

print("\nString cleaning completed.")

# COMMAND ----------

# ==========================================
# DUPLICATE RECORD HANDLING
# ==========================================

assert "cleaned_dataframes" in globals(), (
    "Execute the String Cleaning cell first"
)

deduplicated_dataframes = {}
duplicate_report = []

for name, df in cleaned_dataframes.items():

    business_columns = [
        c for c in df.columns
        if not c.startswith("_")
    ]

    before_count = df.count()

    deduplicated_df = df.dropDuplicates(
        business_columns
    )

    after_count = deduplicated_df.count()

    deduplicated_dataframes[name] = deduplicated_df

    duplicate_report.append({
        "dataset": name,
        "before_records": before_count,
        "after_records": after_count,
        "duplicates_removed": before_count - after_count
    })

display(spark.createDataFrame(duplicate_report))

assert len(deduplicated_dataframes) == 6

print("=" * 60)
print("DUPLICATE RECORD VALIDATION")
print("=" * 60)

print("Total Datasets:", len(deduplicated_dataframes))

print(
    "Total Records:",
    sum(r["after_records"] for r in duplicate_report)
)

print(
    "Duplicates Removed:",
    sum(r["duplicates_removed"] for r in duplicate_report)
)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# PRIMARY KEY INTEGRITY VALIDATION
# ==========================================

from pyspark.sql import functions as F

assert "deduplicated_dataframes" in globals(), (
    "Execute Duplicate Record Handling first"
)

primary_key_report = []

for name, df in deduplicated_dataframes.items():

    pk = PRIMARY_KEYS[name]

    assert pk in df.columns, (
        f"Primary key {pk} missing in {name}. "
        f"Available columns: {df.columns}"
    )

    invalid_keys = df.filter(
        F.col(pk).isNull()
        |
        (F.trim(F.col(pk).cast("string")) == "")
    ).count()

    duplicate_keys = (
        df.groupBy(pk)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    primary_key_report.append({
        "dataset": name,
        "primary_key": pk,
        "invalid_keys": invalid_keys,
        "duplicate_keys": duplicate_keys,
        "status": (
            "PASS"
            if invalid_keys == 0 and duplicate_keys == 0
            else "FAIL"
        )
    })

display(spark.createDataFrame(primary_key_report))

failed_checks = [
    r for r in primary_key_report
    if r["status"] != "PASS"
]

print("=" * 60)
print("PRIMARY KEY INTEGRITY VALIDATION")
print("=" * 60)

print("Total Datasets:", len(primary_key_report))

print(
    "Passed:",
    len(primary_key_report) - len(failed_checks)
)

print("Failed:", len(failed_checks))

assert not failed_checks, "Primary key validation failed"

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 13: INDUSTRY STANDARDIZATION
# ==========================================

from pyspark.sql import functions as F

assert "deduplicated_dataframes" in globals()
assert len(deduplicated_dataframes) == 6

standardized_dataframes = {}
industry_report = []

industry_mapping = {
    "banking": "Banking",
    "healthcare": "Healthcare",
    "health care": "Healthcare",
    "retail": "Retail",
    "manufacturing": "Manufacturing",
    "logistics": "Logistics",
    "insurance": "Insurance",
    "education": "Education",
    "telecom": "Telecom",
    "telecommunications": "Telecom",
    "energy": "Energy",
    "hospitality": "Hospitality",
    "information technology": "Information Technology",
    "it": "Information Technology",
    "e-commerce": "E-Commerce",
    "ecommerce": "E-Commerce"
}

mapping_expr = F.create_map(
    *[
        F.lit(value)
        for pair in industry_mapping.items()
        for value in pair
    ]
)

for name, df in deduplicated_dataframes.items():

    if "industry" in df.columns:

        before = df.select("industry").distinct().count()

        industry_key = F.lower(F.trim(F.col("industry")))

        df = df.withColumn(
            "industry",
            F.coalesce(
                F.element_at(mapping_expr, industry_key),
                F.initcap(F.trim(F.col("industry")))
            )
        )

        after = df.select("industry").distinct().count()

        industry_report.append({
            "dataset": name,
            "before_unique_industries": before,
            "after_unique_industries": after,
            "status": "PASS"
        })

    standardized_dataframes[name] = df

display(spark.createDataFrame(industry_report))

print("Industry standardization completed.")
print("STATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 14: DATA TYPE CONVERSION
# ==========================================

typed_dataframes = {}
datatype_report = []

numeric_columns = {
    "timeline_months": "int",
    "duration_months": "int",
    "estimated_duration_months": "int",
    "team_size": "int",
    "experience_years": "double",
    "project_count": "int",
    "success_rate": "double",
    "project_cost": "double",
    "budget_min": "double",
    "budget_max": "double"
}

for name, df in standardized_dataframes.items():

    for column, target_type in numeric_columns.items():

        if column in df.columns:

            old_type = df.schema[column].dataType.simpleString()

            converted = F.expr(
                f"try_cast(`{column}` AS {target_type})"
            )

            invalid_count = df.filter(
                F.col(column).isNotNull()
                & converted.isNull()
            ).count()

            datatype_report.append({
                "dataset": name,
                "column": column,
                "original_type": old_type,
                "target_type": target_type,
                "invalid_values": invalid_count,
                "status": (
                    "PASS" if invalid_count == 0 else "FAIL"
                )
            })

            df = df.withColumn(column, converted)

    typed_dataframes[name] = df

if datatype_report:
    display(spark.createDataFrame(datatype_report))

failed_conversions = [
    r for r in datatype_report
    if r["status"] == "FAIL"
]

assert not failed_conversions, failed_conversions
assert len(typed_dataframes) == 6

print("Data type conversion completed.")
print("STATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 15: TECHNOLOGY STANDARDIZATION
# ==========================================

technology_dataframes = {}
technology_report = []

technology_columns = [
    "technologies",
    "requested_technologies",
    "technology_stack",
    "technology_name",
    "recommended_technologies"
]

technology_mapping = {
    "databricks": "Databricks",
    "pyspark": "PySpark",
    "python": "Python",
    "power bi": "Power BI",
    "powerbi": "Power BI",
    "aws": "AWS",
    "azure": "Azure",
    "sql": "SQL",
    "tensorflow": "TensorFlow",
    "pytorch": "PyTorch",
    "apache spark": "Apache Spark",
    "snowflake": "Snowflake"
}

import re

for name, df in typed_dataframes.items():

    processed_columns = []

    for column in technology_columns:

        if column in df.columns:

            expression = F.trim(F.col(column))

            for old, new in technology_mapping.items():

                expression = F.regexp_replace(
                    expression,
                    r"(?i)\b" + re.escape(old) + r"\b",
                    new
                )

            df = df.withColumn(column, expression)

            processed_columns.append(column)

    technology_dataframes[name] = df

    technology_report.append({
        "dataset": name,
        "processed_columns": ", ".join(processed_columns),
        "column_count": len(processed_columns),
        "status": "PASS"
    })

display(spark.createDataFrame(technology_report))

print("Technology standardization completed.")
print("STATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 16: BUSINESS RULE VALIDATION
# ==========================================

business_rule_report = []

expected_records = {
    "client_requirements": 20,
    "company_services": 10,
    "project_history": 100,
    "case_studies": 15,
    "technology_capabilities": 15,
    "solution_templates": 15
}

PRIMARY_KEYS = {
    "client_requirements": "requirement_id",
    "company_services": "service_id",
    "project_history": "project_id",
    "case_studies": "case_id",
    "technology_capabilities": "technology_id",
    "solution_templates": "template_id"
}

for name, df in technology_dataframes.items():

    pk = PRIMARY_KEYS[name]

    total_records = df.count()

    invalid_keys = df.filter(
        F.col(pk).isNull()
        | (F.trim(F.col(pk).cast("string")) == "")
    ).count()

    duplicate_keys = (
        df.groupBy(pk)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    business_rule_report.append({
        "dataset": name,
        "rule": "Record Count and Primary Key Integrity",
        "invalid_records": invalid_keys + duplicate_keys,
        "status": (
            "PASS"
            if total_records == expected_records[name]
            and invalid_keys == 0
            and duplicate_keys == 0
            else "FAIL"
        )
    })

    for column in [
        "timeline_months",
        "duration_months",
        "estimated_duration_months",
        "team_size"
    ]:

        if column in df.columns:

            invalid = df.filter(
                F.col(column).isNull()
                | (F.col(column) <= 0)
            ).count()

            business_rule_report.append({
                "dataset": name,
                "rule": f"{column} must be positive",
                "invalid_records": invalid,
                "status": "PASS" if invalid == 0 else "FAIL"
            })

display(spark.createDataFrame(business_rule_report))

failed_rules = [
    r for r in business_rule_report
    if r["status"] == "FAIL"
]

print("Total Rules:", len(business_rule_report))
print("Failed Rules:", len(failed_rules))

assert not failed_rules, failed_rules

print("STATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 17: SILVER METADATA ENRICHMENT
# ==========================================

from datetime import datetime, timezone
import uuid

SILVER_BATCH_ID = str(uuid.uuid4())
SILVER_TIMESTAMP = datetime.now(timezone.utc)

silver_dataframes = {}

SILVER_METADATA_COLUMNS = [
    "_silver_batch_id",
    "_silver_processed_at",
    "_data_quality_status",
    "_data_layer"
]

for name, df in technology_dataframes.items():

    silver_df = (
        df
        .withColumn(
            "_silver_batch_id",
            F.lit(SILVER_BATCH_ID)
        )
        .withColumn(
            "_silver_processed_at",
            F.lit(SILVER_TIMESTAMP).cast("timestamp")
        )
        .withColumn(
            "_data_quality_status",
            F.lit("PASS")
        )
        .withColumn(
            "_data_layer",
            F.lit("SILVER")
        )
    )

    silver_dataframes[name] = silver_df

assert len(silver_dataframes) == 6

print("Silver Batch ID:", SILVER_BATCH_ID)
print("Silver Timestamp:", SILVER_TIMESTAMP)
print("Datasets Enriched:", len(silver_dataframes))

display(
    silver_dataframes["client_requirements"]
    .select(*SILVER_METADATA_COLUMNS)
    .limit(5)
)

print("STATUS: PASS")

# COMMAND ----------

display(spark.sql("""
SHOW TABLES IN `agent-presales`.`presales_agent`
LIKE 'silver_*'
"""))

# COMMAND ----------

# ==========================================
# CELL 18: SILVER DELTA TABLE CREATION
# ==========================================

CATALOG = "agent-presales"
SCHEMA = "presales_agent"

SILVER_TABLES = {
    name: f"`{CATALOG}`.`{SCHEMA}`.`silver_{name}`"
    for name in expected_records
}

existing_targets = [
    t for t in SILVER_TABLES.values()
    if spark.catalog.tableExists(t)
]

assert set(silver_dataframes) == set(expected_records)

skip_existing = bool(existing_targets) and not ALLOW_SNAPSHOT_REBUILD

if skip_existing:
    print("Existing silver tables found; preserving them (ALLOW_SNAPSHOT_REBUILD is False).")
    print("Writes will be skipped to avoid duplicate appends.")

silver_write_report = []

for name, df in silver_dataframes.items():

    table_name = SILVER_TABLES[name]

    if skip_existing:

        silver_write_report.append({
            "dataset": name,
            "silver_table": table_name,
            "records": df.count(),
            "status": "SKIPPED",
            "details": "Table already exists; write skipped to preserve existing data"
        })

        continue

    try:

        (
            df.write
            .format("delta")
            .mode("overwrite" if ALLOW_SNAPSHOT_REBUILD else "append")
            .option("overwriteSchema", "true")
            .saveAsTable(table_name)
        )

        silver_write_report.append({
            "dataset": name,
            "silver_table": table_name,
            "records": df.count(),
            "status": "PASS",
            "details": "Table created successfully"
        })

    except Exception as e:

        silver_write_report.append({
            "dataset": name,
            "silver_table": table_name,
            "records": 0,
            "status": "FAIL",
            "details": str(e)
        })

display(spark.createDataFrame(silver_write_report))

failed_writes = [
    r for r in silver_write_report
    if r["status"] == "FAIL"
]

assert not failed_writes, failed_writes

if skip_existing:
    print("Silver tables already exist; no tables were modified.")
    print("STATUS: PASS (existing tables preserved)")
else:
    print("Silver Delta tables created successfully.")
    print("STATUS: PASS")

# COMMAND ----------

display(spark.sql("""
SHOW TABLES IN `agent-presales`.`presales_agent`
LIKE 'silver_*'
"""))

# COMMAND ----------

# ==========================================
# CELL 19: SILVER TABLE VALIDATION
# ==========================================

silver_validation_report = []

for name, table_name in SILVER_TABLES.items():

    df = spark.table(table_name)

    actual_records = df.count()
    expected = expected_records[name]

    table_details = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()

    table_format = table_details["format"]

    metadata_valid = all(
        column in df.columns
        for column in SILVER_METADATA_COLUMNS
    )

    pk = PRIMARY_KEYS[name]

    invalid_keys = df.filter(
        F.col(pk).isNull()
        | (F.trim(F.col(pk).cast("string")) == "")
    ).count()

    duplicate_keys = (
        df.groupBy(pk)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if skip_existing:

        # Tables preserved from an earlier run; validate a single
        # consistent batch instead of this run's batch ID.
        batch_mismatch = (
            df.select("_silver_batch_id")
            .distinct()
            .count() - 1
        )

    else:

        batch_mismatch = df.filter(
            ~F.col("_silver_batch_id").eqNullSafe(
                F.lit(SILVER_BATCH_ID)
            )
        ).count()

    passed = (
        actual_records == expected
        and table_format == "delta"
        and metadata_valid
        and invalid_keys == 0
        and duplicate_keys == 0
        and batch_mismatch == 0
    )

    silver_validation_report.append({
        "dataset": name,
        "expected_records": expected,
        "actual_records": actual_records,
        "table_format": table_format,
        "metadata_valid": metadata_valid,
        "invalid_keys": invalid_keys,
        "duplicate_keys": duplicate_keys,
        "batch_mismatch": batch_mismatch,
        "status": "PASS" if passed else "FAIL"
    })

display(spark.createDataFrame(silver_validation_report))

failed_tables = [
    r for r in silver_validation_report
    if r["status"] == "FAIL"
]

print("Total Tables:", len(silver_validation_report))
print("Failed Tables:", len(failed_tables))

assert not failed_tables, failed_tables

print("STATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 20: SILVER AUDIT PERSISTENCE
# ==========================================

SILVER_AUDIT_TABLE = (
    "`agent-presales`.`presales_agent`."
    "`silver_ingestion_audit`"
)

silver_audit_records = []

for item in silver_validation_report:

    name = item["dataset"]

    silver_audit_records.append({
        "batch_id": SILVER_BATCH_ID,
        "dataset": name,
        "bronze_table": (
            f"`agent-presales`.`presales_agent`."
            f"`bronze_{name}`"
        ),
        "silver_table": SILVER_TABLES[name],
        "expected_records": item["expected_records"],
        "actual_records": item["actual_records"],
        "table_format": item["table_format"],
        "status": item["status"],
        "processed_at": SILVER_TIMESTAMP
    })

silver_audit_df = spark.createDataFrame(
    silver_audit_records
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_AUDIT_TABLE} (
    batch_id STRING,
    dataset STRING,
    bronze_table STRING,
    silver_table STRING,
    expected_records BIGINT,
    actual_records BIGINT,
    table_format STRING,
    status STRING,
    processed_at TIMESTAMP
)
USING DELTA
""")

silver_audit_df.createOrReplaceTempView(
    "current_silver_audit"
)

spark.sql(f"""
MERGE INTO {SILVER_AUDIT_TABLE} AS target
USING current_silver_audit AS source
ON target.batch_id = source.batch_id
AND target.dataset = source.dataset
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

current_silver_audit = spark.table(
    SILVER_AUDIT_TABLE
).filter(
    F.col("batch_id") == SILVER_BATCH_ID
)

display(current_silver_audit)

assert current_silver_audit.count() == 6

print("Silver audit persisted successfully.")
print("STATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 21: FINAL SILVER LAYER VALIDATION
# ==========================================

current_silver_audit = spark.table(
    SILVER_AUDIT_TABLE
).filter(
    F.col("batch_id") == SILVER_BATCH_ID
)

audit_records = current_silver_audit.count()

unique_datasets = (
    current_silver_audit
    .select("dataset")
    .distinct()
    .count()
)

passed_audits = current_silver_audit.filter(
    F.col("status") == "PASS"
).count()

failed_audits = audit_records - passed_audits

verified_records = sum(
    r["actual_records"]
    for r in silver_validation_report
)

expected_total = sum(expected_records.values())

final_checks = {
    "Dataset Availability": len(silver_dataframes) == 6,
    "Data Type Validation": not failed_conversions,
    "Business Rule Validation": not failed_rules,
    "Silver Table Creation": not failed_writes,
    "Silver Table Validation": not failed_tables,
    "Audit Record Count": audit_records == 6,
    "Audit Dataset Uniqueness": unique_datasets == 6,
    "Audit Status": failed_audits == 0,
    "Record Reconciliation": verified_records == expected_total
}

final_report = [
    {
        "component": name,
        "status": "PASS" if result else "FAIL"
    }
    for name, result in final_checks.items()
]

display(spark.createDataFrame(final_report))

failed_checks = [
    r for r in final_report
    if r["status"] == "FAIL"
]

print("=" * 60)
print("DATAPATTERN AI PRE-SALES AGENT")
print("FINAL SILVER LAYER VALIDATION")
print("=" * 60)

print("Total Silver Tables:", len(SILVER_TABLES))
print("Expected Records:", expected_total)
print("Verified Records:", verified_records)
print("Audit Records:", audit_records)
print("Passed Audits:", passed_audits)
print("Failed Audits:", failed_audits)

print("Total Checks:", len(final_report))
print("Passed Checks:", len(final_report) - len(failed_checks))
print("Failed Checks:", len(failed_checks))

if not failed_checks:

    NOTEBOOK_04_STATUS = "COMPLETED"

    print("\nSTATUS:", NOTEBOOK_04_STATUS)
    print("READY FOR NOTEBOOK 05 - GOLD LAYER")

else:

    NOTEBOOK_04_STATUS = "BLOCKED"

    print("\nSTATUS:", NOTEBOOK_04_STATUS)

    for item in failed_checks:
        print(item["component"], ": FAIL")

assert not failed_checks, "Silver Layer validation blocked."

# COMMAND ----------

print("PHASE 3 SILVER VALIDATED")

# COMMAND ----------


