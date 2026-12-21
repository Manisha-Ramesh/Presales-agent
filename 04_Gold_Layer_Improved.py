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

EXPECTED_COUNTS = {
    "client_requirements": 20,
    "company_services": 10,
    "project_history": 100,
    "case_studies": 15,
    "technology_capabilities": 15,
    "solution_templates": 15
}

DATASETS = list(EXPECTED_COUNTS)

PRIMARY_KEYS = {
    "client_requirements": "requirement_id",
    "company_services": "service_id",
    "project_history": "project_id",
    "case_studies": "case_id",
    "technology_capabilities": "technology_id",
    "solution_templates": "template_id"
}

SILVER_TABLES = {
    name: f"{TARGET_SCHEMA}.`silver_{name}`"
    for name in DATASETS
}

SILVER_AUDIT_TABLE = (
    f"{TARGET_SCHEMA}.`silver_ingestion_audit`"
)

GOLD_DATASETS = [
    "industry_analytics",
    "service_analytics",
    "technology_coverage",
    "requirement_enrichment",
    "service_matching",
    "project_matching",
    "case_study_matching",
    "solution_matching",
    "presales_recommendations"
]

GOLD_TABLES = {
    name: f"{TARGET_SCHEMA}.`gold_{name}`"
    for name in GOLD_DATASETS
}

GOLD_AUDIT_TABLE = (
    f"{TARGET_SCHEMA}.`gold_processing_audit`"
)

print("=" * 60)
print(PROJECT_NAME)
print("NOTEBOOK 05 - GOLD LAYER")
print("=" * 60)

print("Catalog:", CATALOG)
print("Schema:", SCHEMA)
print("Silver Tables:", len(SILVER_TABLES))
print("Expected Source Records:", sum(EXPECTED_COUNTS.values()))
print("Planned Gold Business Tables:", len(GOLD_TABLES))

print("\nSTATUS: CONFIGURATION COMPLETED")

# COMMAND ----------

# ==========================================
# CELL 2: LIBRARIES AND BATCH CONFIGURATION
# ==========================================

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from datetime import datetime, timezone
from uuid import uuid4

import re

GOLD_BATCH_ID = str(uuid4())
GOLD_TIMESTAMP = datetime.now(timezone.utc)

TOP_N = 3

gold_dataframes = {}
gold_validation_report = []

NOTEBOOK_05_STATUS = "IN_PROGRESS"

print("Spark Version:", spark.version)
print("Gold Batch ID:", GOLD_BATCH_ID)
print("Processing Timestamp:", GOLD_TIMESTAMP)
print("Top Recommendations:", TOP_N)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 3: SILVER TABLE AVAILABILITY
# ==========================================

available_tables = {
    row["tableName"]
    for row in spark.sql(
        f"SHOW TABLES IN {TARGET_SCHEMA}"
    ).collect()
}

availability_report = []

for name in DATASETS:

    table_name = f"silver_{name}"

    availability_report.append({
        "dataset": name,
        "table_name": table_name,
        "exists": table_name in available_tables,
        "status": (
            "PASS"
            if table_name in available_tables
            else "FAIL"
        )
    })

display(spark.createDataFrame(availability_report))

assert all(
    item["exists"]
    for item in availability_report
), "Missing Silver tables"

assert "silver_ingestion_audit" in available_tables, (
    "Silver audit table not found"
)

print("Available Silver Tables:", len(availability_report))
print("Silver Audit Table: AVAILABLE")

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 4: LOAD SILVER DATASETS
# ==========================================

silver_dataframes = {}
silver_load_report = []

for name, table_name in SILVER_TABLES.items():

    df = spark.table(table_name)

    actual_records = df.count()
    expected_records = EXPECTED_COUNTS[name]

    table_format = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()["format"]

    silver_dataframes[name] = df

    silver_load_report.append({
        "dataset": name,
        "expected_records": expected_records,
        "actual_records": actual_records,
        "columns": len(df.columns),
        "table_format": table_format,
        "status": (
            "PASS"
            if actual_records == expected_records
            and table_format == "delta"
            else "FAIL"
        )
    })

display(spark.createDataFrame(silver_load_report))

assert all(
    item["status"] == "PASS"
    for item in silver_load_report
), "Silver dataset loading failed"

print("Loaded Datasets:", len(silver_dataframes))

print(
    "Total Source Records:",
    sum(r["actual_records"] for r in silver_load_report)
)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 5: SILVER AUDIT AND METADATA VALIDATION
# ==========================================

REQUIRED_METADATA = [
    "_source_file",
    "_source_path",
    "_ingestion_timestamp",
    "_batch_id",
    "_dataset_name",
    "_silver_batch_id",
    "_silver_processed_at",
    "_data_quality_status",
    "_data_layer"
]

silver_batch_ids = set()

for name, df in silver_dataframes.items():

    missing = set(REQUIRED_METADATA) - set(df.columns)

    assert not missing, (
        f"{name}: Missing metadata {missing}"
    )

    batches = df.select(
        "_silver_batch_id"
    ).distinct().collect()

    assert len(batches) == 1, (
        f"{name}: Multiple Silver batches"
    )

    batch_id = batches[0]["_silver_batch_id"]

    assert batch_id is not None

    silver_batch_ids.add(batch_id)

    invalid_metadata = df.filter(
        ~F.col("_data_layer").eqNullSafe(F.lit("SILVER"))
        |
        ~F.col("_data_quality_status").eqNullSafe(F.lit("PASS"))
        |
        ~F.col("_dataset_name").eqNullSafe(F.lit(name))
    ).count()

    assert invalid_metadata == 0, name

assert len(silver_batch_ids) == 1, (
    "Silver tables belong to different batches"
)

SOURCE_SILVER_BATCH_ID = next(iter(silver_batch_ids))

# The audit table is keyed by the validating run's batch id,
# which can differ from the batch id stored in the silver tables.
# Use the most recent audit row per dataset instead.
silver_audit_df = (
    spark.table(SILVER_AUDIT_TABLE)
    .withColumn(
        "_audit_rank",
        F.row_number().over(
            Window.partitionBy("dataset")
            .orderBy(F.col("processed_at").desc())
        )
    )
    .filter(F.col("_audit_rank") == 1)
    .drop("_audit_rank")
)

audit_rows = silver_audit_df.collect()

assert len(audit_rows) == 6

assert {
    row["dataset"] for row in audit_rows
} == set(DATASETS)

assert all(
    row["status"] == "PASS"
    and row["actual_records"] == EXPECTED_COUNTS[row["dataset"]]
    and row["expected_records"] == EXPECTED_COUNTS[row["dataset"]]
    and row["table_format"] == "delta"
    for row in audit_rows
), "Silver audit validation failed"

display(silver_audit_df)

print("Source Silver Batch:", SOURCE_SILVER_BATCH_ID)
print("Verified Audit Records:", len(audit_rows))

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 6: SOURCE SCHEMA VALIDATION
# ==========================================

REQUIRED_COLUMNS = {

    "client_requirements": [
        "requirement_id",
        "industry",
        "company_size",
        "client_requirement",
        "budget_range",
        "timeline_months",
        "use_cases",
        "requested_technologies"
    ],

    "company_services": [
        "service_id",
        "service_name",
        "description",
        "technologies",
        "target_industries",
        "capabilities"
    ],

    "project_history": [
        "project_id",
        "project_name",
        "client_name",
        "industry",
        "service_category",
        "business_problem",
        "solution_delivered",
        "technology_stack",
        "project_scope",
        "duration_months",
        "team_size",
        "project_cost_inr",
        "delivery_model",
        "project_status",
        "completion_year",
        "business_outcome",
        "improvement_percent"
    ],

    "case_studies": [
        "case_id",
        "industry",
        "solution_name",
        "client_problem",
        "solution",
        "technologies",
        "outcome"
    ],

    "technology_capabilities": [
        "technology_id",
        "technology",
        "description",
        "industries",
        "use_cases",
        "relevance"
    ],

    "solution_templates": [
        "template_id",
        "problem_type",
        "recommended_solution",
        "architecture",
        "expected_deliverables",
        "recommended_team"
    ]
}

schema_report = []

for name, df in silver_dataframes.items():

    missing = sorted(
        set(REQUIRED_COLUMNS[name]) - set(df.columns)
    )

    schema_report.append({
        "dataset": name,
        "required_business_columns": len(REQUIRED_COLUMNS[name]),
        "missing_columns": ", ".join(missing),
        "status": "PASS" if not missing else "FAIL"
    })

    print("\nDATASET:", name)
    df.printSchema()

display(spark.createDataFrame(schema_report))

assert all(
    item["status"] == "PASS"
    for item in schema_report
), "Required business columns missing"

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 7: PRIMARY KEY VALIDATION
# ==========================================

primary_key_report = []

for name, df in silver_dataframes.items():

    pk = PRIMARY_KEYS[name]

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

assert all(
    item["status"] == "PASS"
    for item in primary_key_report
), "Primary key validation failed"

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 8: NUMERIC DATA TYPE CORRECTION
# ==========================================

prepared_dataframes = dict(silver_dataframes)

numeric_report = []

NUMERIC_TYPES = {
    "project_cost_inr": "decimal(20,2)",
    "completion_year": "int",
    "improvement_percent": "double",
    "duration_months": "int",
    "team_size": "int",
    "timeline_months": "int"
}

for name, df in prepared_dataframes.items():

    for column, target_type in NUMERIC_TYPES.items():

        if column not in df.columns:
            continue

        original_type = df.schema[column].dataType.simpleString()

        if column == "project_cost_inr":

            clean_value = F.regexp_replace(
                F.trim(F.col(column).cast("string")),
                r"(?i)INR|₹|,",
                ""
            )

        elif column == "improvement_percent":

            clean_value = F.regexp_replace(
                F.trim(F.col(column).cast("string")),
                r"%",
                ""
            )

        else:

            clean_value = F.trim(
                F.col(column).cast("string")
            )

        df = df.withColumn(
            "_numeric_temp",
            F.trim(clean_value)
        )

        converted = F.expr(
            f"try_cast(_numeric_temp AS {target_type})"
        )

        invalid_condition = (
            F.col(column).isNull()
            | converted.isNull()
        )

        if target_type == "int":

            invalid_condition = (
                invalid_condition
                |
                ~F.col("_numeric_temp").rlike(r"^[+-]?\d+$")
            )

        invalid_records = df.filter(
            invalid_condition
        ).count()

        numeric_report.append({
            "dataset": name,
            "column": column,
            "original_type": original_type,
            "target_type": target_type,
            "invalid_records": invalid_records,
            "status": (
                "PASS" if invalid_records == 0 else "FAIL"
            )
        })

        df = (
            df.withColumn(column, converted)
            .drop("_numeric_temp")
        )

    prepared_dataframes[name] = df

display(spark.createDataFrame(numeric_report))

assert all(
    item["status"] == "PASS"
    for item in numeric_report
), "Numeric conversion failed"

print("Numeric Columns Validated:", len(numeric_report))
print("\nSTATUS: PASS")


# COMMAND ----------

# ==========================================
# CELL 9: NUMERIC BUSINESS RULE VALIDATION
# ==========================================

projects = prepared_dataframes["project_history"]
requirements = prepared_dataframes["client_requirements"]

numeric_rules = [
    (
        "Positive project cost",
        projects,
        F.col("project_cost_inr") <= 0
    ),
    (
        "Positive project duration",
        projects,
        F.col("duration_months") <= 0
    ),
    (
        "Positive team size",
        projects,
        F.col("team_size") <= 0
    ),
    (
        "Valid completion year",
        projects,
        ~F.col("completion_year").between(
            1900,
            GOLD_TIMESTAMP.year
        )
    ),
    (
        "Finite improvement percentage",
        projects,
        F.isnan("improvement_percent")
        |
        (
            F.abs(F.col("improvement_percent"))
            == F.lit(float("inf"))
        )
    ),
    (
        "Positive client timeline",
        requirements,
        F.col("timeline_months") <= 0
    )
]

business_rule_report = []

for rule, df, condition in numeric_rules:

    invalid = df.filter(condition).count()

    business_rule_report.append({
        "rule": rule,
        "invalid_records": invalid,
        "status": "PASS" if invalid == 0 else "FAIL"
    })

display(spark.createDataFrame(business_rule_report))

assert all(
    item["status"] == "PASS"
    for item in business_rule_report
), "Gold numeric business rules failed"

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 10: TECHNOLOGY STANDARDIZATION
# ==========================================

TECHNOLOGY_ALIASES = {
    "powerbi": "power bi",
    "power bi": "power bi",
    "pyspark": "pyspark",
    "py spark": "pyspark",
    "databricks": "databricks",
    "amazon web services": "aws",
    "aws": "aws",
    "microsoft azure": "azure",
    "azure": "azure",
    "google cloud platform": "gcp",
    "google cloud": "gcp",
    "gcp": "gcp",
    "apache spark": "apache spark",
    "spark": "apache spark",
    "tensorflow": "tensorflow",
    "pytorch": "pytorch",
    "python": "python",
    "sql": "sql",
    "snowflake": "snowflake",
    "apache kafka": "kafka",
    "kafka": "kafka"
}

technology_map = F.create_map(
    *[
        F.lit(value)
        for pair in TECHNOLOGY_ALIASES.items()
        for value in pair
    ]
)

def normalize_technology_array(column):

    values = F.split(
        F.lower(
            F.coalesce(column.cast("string"), F.lit(""))
        ),
        r"[,;|\n]+"
    )

    values = F.transform(
        values,
        lambda x: F.trim(
            F.regexp_replace(x, r"\s+", " ")
        )
    )

    values = F.filter(
        values,
        lambda x: x != ""
    )

    values = F.transform(
        values,
        lambda x: F.coalesce(
            F.element_at(technology_map, x),
            x
        )
    )

    return F.sort_array(F.array_distinct(values))


TECHNOLOGY_COLUMNS = {
    "client_requirements": "requested_technologies",
    "company_services": "technologies",
    "project_history": "technology_stack",
    "case_studies": "technologies",
    "technology_capabilities": "technology"
}

for name, column in TECHNOLOGY_COLUMNS.items():

    prepared_dataframes[name] = (
        prepared_dataframes[name]
        .withColumn(
            "normalized_technologies",
            normalize_technology_array(F.col(column))
        )
    )

display(
    prepared_dataframes["technology_capabilities"]
    .select(
        "technology_id",
        "technology",
        "normalized_technologies"
    )
)

print("Technology Datasets Normalized:", len(TECHNOLOGY_COLUMNS))
print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 11: MATCHING HELPER FUNCTIONS
# ==========================================

INDUSTRY_ALIASES = {
    "health care": "healthcare",
    "telecommunications": "telecom",
    "it": "information technology",
    "ecommerce": "e-commerce",
    "e commerce": "e-commerce"
}

industry_map = F.create_map(
    *[
        F.lit(value)
        for pair in INDUSTRY_ALIASES.items()
        for value in pair
    ]
)

def normalize_industry(column):

    value = F.lower(
        F.trim(
            F.regexp_replace(column, r"\s+", " ")
        )
    )

    return F.coalesce(
        F.element_at(industry_map, value),
        value
    )


def industry_array(column):

    values = F.split(
        F.coalesce(column, F.lit("")),
        r"[,;|\n]+"
    )

    values = F.transform(
        values,
        lambda x: normalize_industry(x)
    )

    return F.array_distinct(
        F.filter(values, lambda x: x != "")
    )


STOP_WORDS = [
    "a", "an", "the", "and", "or",
    "for", "to", "of", "in", "on",
    "with", "by", "is", "are",
    "using", "based", "from", "that",
    "we", "our", "need", "want"
]

stop_word_array = F.array(
    *[F.lit(word) for word in STOP_WORDS]
)

def text_tokens(*columns):

    combined = F.concat_ws(" ", *columns)

    cleaned = F.regexp_replace(
        F.lower(combined),
        r"[^a-z0-9]+",
        " "
    )

    tokens = F.split(F.trim(cleaned), r"\s+")

    tokens = F.filter(
        tokens,
        lambda x: F.length(x) > 1
    )

    return F.array_distinct(
        F.array_except(tokens, stop_word_array)
    )


def coverage_score(requested, available):

    return F.when(
        F.size(requested) > 0,

        F.size(
            F.array_intersect(requested, available)
        ) / F.size(requested) * 100.0

    ).otherwise(F.lit(0.0))


for name, df in prepared_dataframes.items():

    if "industry" in df.columns:

        df = df.withColumn(
            "industry_key",
            normalize_industry(F.col("industry"))
        )

    prepared_dataframes[name] = df

prepared_dataframes["company_services"] = (
    prepared_dataframes["company_services"]
    .withColumn(
        "industry_keys",
        industry_array(F.col("target_industries"))
    )
)

prepared_dataframes["technology_capabilities"] = (
    prepared_dataframes["technology_capabilities"]
    .withColumn(
        "industry_keys",
        industry_array(F.col("industries"))
    )
)

print("Industry normalization completed.")
print("Matching functions initialized.")

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 12: INDUSTRY ANALYTICS
# ==========================================

projects = prepared_dataframes["project_history"]

gold_industry_analytics = (
    projects
    .groupBy("industry_key")
    .agg(
        F.count("*").alias("total_projects"),

        F.countDistinct("client_name")
        .alias("unique_clients"),

        F.countDistinct("service_category")
        .alias("service_categories"),

        F.round(F.avg("project_cost_inr"), 2)
        .alias("avg_project_cost_inr"),

        F.sum("project_cost_inr")
        .alias("total_project_cost_inr"),

        F.round(F.avg("duration_months"), 2)
        .alias("avg_duration_months"),

        F.round(F.avg("team_size"), 2)
        .alias("avg_team_size"),

        F.round(F.avg("improvement_percent"), 2)
        .alias("avg_improvement_percent"),

        F.max("completion_year")
        .alias("latest_completion_year")
    )
)

gold_dataframes["industry_analytics"] = (
    gold_industry_analytics
)

display(
    gold_industry_analytics.orderBy(
        F.desc("total_projects")
    )
)

print("Industry Analytics Records:",
      gold_industry_analytics.count())

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 13: SERVICE ANALYTICS
# ==========================================

gold_service_analytics = (
    prepared_dataframes["project_history"]
    .groupBy("service_category")
    .agg(
        F.count("*")
        .alias("total_projects"),

        F.countDistinct("industry_key")
        .alias("industries_served"),

        F.round(F.avg("project_cost_inr"), 2)
        .alias("avg_project_cost_inr"),

        F.round(F.avg("duration_months"), 2)
        .alias("avg_duration_months"),

        F.round(F.avg("team_size"), 2)
        .alias("avg_team_size"),

        F.round(F.avg("improvement_percent"), 2)
        .alias("avg_improvement_percent"),

        F.sort_array(
            F.collect_set("project_status")
        ).alias("observed_project_statuses")
    )
)

gold_dataframes["service_analytics"] = (
    gold_service_analytics
)

display(
    gold_service_analytics.orderBy(
        F.desc("total_projects")
    )
)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 14: TECHNOLOGY COVERAGE
# ==========================================

project_technology_usage = (
    prepared_dataframes["project_history"]
    .select(
        "project_id",
        "industry_key",
        F.explode("normalized_technologies")
        .alias("technology_key")
    )
    .groupBy("technology_key")
    .agg(
        F.countDistinct("project_id")
        .alias("historical_project_count"),

        F.countDistinct("industry_key")
        .alias("historical_industry_count")
    )
)

technology_catalog = (
    prepared_dataframes["technology_capabilities"]
    .select(
        "technology_id",
        "technology",
        "description",
        "industries",
        "use_cases",
        "relevance",
        F.explode("normalized_technologies")
        .alias("technology_key")
    )
)

gold_technology_coverage = (
    technology_catalog
    .join(
        project_technology_usage,
        "technology_key",
        "left"
    )
    .fillna({
        "historical_project_count": 0,
        "historical_industry_count": 0
    })
    .withColumn(
        "historical_evidence_available",
        F.col("historical_project_count") > 0
    )
)

gold_dataframes["technology_coverage"] = (
    gold_technology_coverage
)

display(gold_technology_coverage)

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 15: REQUIREMENT ENRICHMENT
# ==========================================

available_technologies = (
    prepared_dataframes["technology_capabilities"]
    .select(
        F.explode("normalized_technologies")
        .alias("technology_key")
    )
    .agg(
        F.sort_array(
            F.collect_set("technology_key")
        ).alias("available_technologies")
    )
)

case_industry_counts = (
    prepared_dataframes["case_studies"]
    .groupBy("industry_key")
    .agg(
        F.count("*").alias("industry_case_studies")
    )
)

gold_requirement_enrichment = (
    prepared_dataframes["client_requirements"]

    .join(
        gold_industry_analytics.select(
            "industry_key",
            "total_projects",
            "avg_project_cost_inr",
            "avg_duration_months",
            "avg_team_size"
        ),
        "industry_key",
        "left"
    )

    .join(
        case_industry_counts,
        "industry_key",
        "left"
    )

    .crossJoin(available_technologies)

    .fillna({
        "total_projects": 0,
        "industry_case_studies": 0
    })

    .withColumn(
        "requested_technology_count",
        F.size("normalized_technologies")
    )

    .withColumn(
        "matched_technologies",
        F.array_intersect(
            "normalized_technologies",
            "available_technologies"
        )
    )

    .withColumn(
        "missing_technologies",
        F.array_except(
            "normalized_technologies",
            "available_technologies"
        )
    )

    .withColumn(
        "technology_coverage_percent",
        F.when(
            F.col("requested_technology_count") > 0,
            F.round(
                coverage_score(
                    F.col("normalized_technologies"),
                    F.col("available_technologies")
                ),
                2
            )
        )
    )

    .withColumn(
        "industry_experience_status",
        F.when(
            F.col("total_projects") > 0,
            "HISTORICAL_EXPERIENCE_AVAILABLE"
        ).otherwise("NO_DIRECT_INDUSTRY_HISTORY")
    )

    .withColumn(
        "requirement_tokens",
        text_tokens(
            F.col("client_requirement"),
            F.col("use_cases")
        )
    )
)

gold_dataframes["requirement_enrichment"] = (
    gold_requirement_enrichment
)

display(
    gold_requirement_enrichment.select(
        "requirement_id",
        "industry",
        "total_projects",
        "industry_case_studies",
        "matched_technologies",
        "missing_technologies",
        "technology_coverage_percent",
        "industry_experience_status"
    )
)

assert gold_requirement_enrichment.count() == 20

print("Enriched Requirements: 20")
print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 16: COMPANY SERVICE MATCHING
# ==========================================

requirement_base = (
    gold_requirement_enrichment.select(
        "requirement_id",
        "industry_key",
        "timeline_months",
        "requirement_tokens",

        F.col("normalized_technologies")
        .alias("requested_tech")
    )
)

service_base = (
    prepared_dataframes["company_services"]
    .select(
        "service_id",
        "service_name",
        "description",
        "capabilities",
        "industry_keys",

        F.col("normalized_technologies")
        .alias("service_tech"),

        text_tokens(
            F.col("service_name"),
            F.col("description"),
            F.col("capabilities")
        ).alias("service_tokens")
    )
)

service_candidates = (
    requirement_base.crossJoin(service_base)

    .withColumn(
        "industry_score",
        F.when(
            F.array_contains(
                F.col("industry_keys"),
                F.col("industry_key")
            ),
            100.0
        ).otherwise(0.0)
    )

    .withColumn(
        "technology_score",
        coverage_score(
            F.col("requested_tech"),
            F.col("service_tech")
        )
    )

    .withColumn(
        "text_score",
        coverage_score(
            F.col("requirement_tokens"),
            F.col("service_tokens")
        )
    )

    .withColumn(
        "matched_technologies",
        F.array_intersect(
            "requested_tech",
            "service_tech"
        )
    )

    .withColumn(
        "match_score",
        F.round(
            F.col("industry_score") * 0.30
            + F.col("technology_score") * 0.40
            + F.col("text_score") * 0.30,
            2
        )
    )
)

service_window = Window.partitionBy(
    "requirement_id"
).orderBy(
    F.desc("match_score"),
    F.asc("service_id")
)

gold_service_matching = (
    service_candidates
    .withColumn(
        "recommendation_rank",
        F.row_number().over(service_window)
    )
    .filter(F.col("recommendation_rank") <= TOP_N)
)

gold_dataframes["service_matching"] = (
    gold_service_matching
)

display(
    gold_service_matching.select(
        "requirement_id",
        "service_id",
        "service_name",
        "industry_score",
        "technology_score",
        "text_score",
        "match_score",
        "recommendation_rank"
    ).orderBy(
        "requirement_id",
        "recommendation_rank"
    )
)

print("Service Candidates:", service_candidates.count())
print("Ranked Services:", gold_service_matching.count())

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 17: HISTORICAL PROJECT MATCHING
# ==========================================

project_base = (
    prepared_dataframes["project_history"]
    .select(
        "project_id",
        "project_name",
        "service_category",
        "business_problem",
        "solution_delivered",
        "duration_months",
        "team_size",
        "project_cost_inr",
        "business_outcome",
        "improvement_percent",
        "project_status",

        F.col("industry_key")
        .alias("project_industry"),

        F.col("normalized_technologies")
        .alias("project_tech"),

        text_tokens(
            F.col("project_name"),
            F.col("business_problem"),
            F.col("solution_delivered"),
            F.col("project_scope")
        ).alias("project_tokens")
    )
)

project_candidates = (
    requirement_base.crossJoin(project_base)

    .withColumn(
        "industry_score",
        F.when(
            F.col("industry_key")
            == F.col("project_industry"),
            100.0
        ).otherwise(0.0)
    )

    .withColumn(
        "technology_score",
        coverage_score(
            F.col("requested_tech"),
            F.col("project_tech")
        )
    )

    .withColumn(
        "text_score",
        coverage_score(
            F.col("requirement_tokens"),
            F.col("project_tokens")
        )
    )

    .withColumn(
        "timeline_score",
        F.when(
            F.col("duration_months")
            <= F.col("timeline_months"),
            100.0
        ).otherwise(
            F.col("timeline_months")
            / F.col("duration_months") * 100.0
        )
    )

    .withColumn(
        "match_score",
        F.round(
            F.col("industry_score") * 0.30
            + F.col("technology_score") * 0.30
            + F.col("text_score") * 0.25
            + F.col("timeline_score") * 0.15,
            2
        )
    )
)

project_window = Window.partitionBy(
    "requirement_id"
).orderBy(
    F.desc("match_score"),
    F.asc("project_id")
)

gold_project_matching = (
    project_candidates
    .withColumn(
        "recommendation_rank",
        F.row_number().over(project_window)
    )
    .filter(F.col("recommendation_rank") <= TOP_N)
)

gold_dataframes["project_matching"] = (
    gold_project_matching
)

display(
    gold_project_matching.select(
        "requirement_id",
        "project_id",
        "project_name",
        "project_cost_inr",
        "duration_months",
        "match_score",
        "recommendation_rank"
    ).orderBy(
        "requirement_id",
        "recommendation_rank"
    )
)

print("Project Candidates:", project_candidates.count())
print("Ranked Projects:", gold_project_matching.count())

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 18: CASE STUDY MATCHING
# ==========================================

case_base = (
    prepared_dataframes["case_studies"]
    .select(
        "case_id",
        "solution_name",
        "client_problem",
        "solution",
        "outcome",

        F.col("industry_key")
        .alias("case_industry"),

        F.col("normalized_technologies")
        .alias("case_tech"),

        text_tokens(
            F.col("solution_name"),
            F.col("client_problem"),
            F.col("solution")
        ).alias("case_tokens")
    )
)

case_candidates = (
    requirement_base.crossJoin(case_base)

    .withColumn(
        "industry_score",
        F.when(
            F.col("industry_key")
            == F.col("case_industry"),
            100.0
        ).otherwise(0.0)
    )

    .withColumn(
        "technology_score",
        coverage_score(
            F.col("requested_tech"),
            F.col("case_tech")
        )
    )

    .withColumn(
        "text_score",
        coverage_score(
            F.col("requirement_tokens"),
            F.col("case_tokens")
        )
    )

    .withColumn(
        "match_score",
        F.round(
            F.col("industry_score") * 0.35
            + F.col("technology_score") * 0.30
            + F.col("text_score") * 0.35,
            2
        )
    )
)

case_window = Window.partitionBy(
    "requirement_id"
).orderBy(
    F.desc("match_score"),
    F.asc("case_id")
)

gold_case_study_matching = (
    case_candidates
    .withColumn(
        "recommendation_rank",
        F.row_number().over(case_window)
    )
    .filter(F.col("recommendation_rank") <= TOP_N)
)

gold_dataframes["case_study_matching"] = (
    gold_case_study_matching
)

display(
    gold_case_study_matching.select(
        "requirement_id",
        "case_id",
        "solution_name",
        "match_score",
        "recommendation_rank"
    ).orderBy(
        "requirement_id",
        "recommendation_rank"
    )
)

print("Case Study Candidates:", case_candidates.count())
print("Ranked Case Studies:", gold_case_study_matching.count())

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 19: SOLUTION TEMPLATE MATCHING
# ==========================================

template_base = (
    prepared_dataframes["solution_templates"]
    .select(
        "template_id",
        "problem_type",
        "recommended_solution",
        "architecture",
        "expected_deliverables",
        "recommended_team",

        text_tokens(
            F.col("problem_type"),
            F.col("recommended_solution")
        ).alias("problem_tokens"),

        text_tokens(
            F.col("recommended_solution"),
            F.col("architecture"),
            F.col("expected_deliverables")
        ).alias("solution_tokens")
    )
)

solution_candidates = (
    requirement_base.crossJoin(template_base)

    .withColumn(
        "problem_score",
        coverage_score(
            F.col("problem_tokens"),
            F.col("requirement_tokens")
        )
    )

    .withColumn(
        "solution_score",
        coverage_score(
            F.col("requirement_tokens"),
            F.col("solution_tokens")
        )
    )

    .withColumn(
        "match_score",
        F.round(
            F.col("problem_score") * 0.60
            + F.col("solution_score") * 0.40,
            2
        )
    )
)

solution_window = Window.partitionBy(
    "requirement_id"
).orderBy(
    F.desc("match_score"),
    F.asc("template_id")
)

gold_solution_matching = (
    solution_candidates
    .withColumn(
        "recommendation_rank",
        F.row_number().over(solution_window)
    )
    .filter(F.col("recommendation_rank") <= TOP_N)
)

gold_dataframes["solution_matching"] = (
    gold_solution_matching
)

display(
    gold_solution_matching.select(
        "requirement_id",
        "template_id",
        "problem_type",
        "recommended_solution",
        "match_score",
        "recommendation_rank"
    ).orderBy(
        "requirement_id",
        "recommendation_rank"
    )
)

print("Solution Candidates:", solution_candidates.count())
print("Ranked Solutions:", gold_solution_matching.count())

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 20: CONSOLIDATED RECOMMENDATIONS
# ==========================================

best_service = (
    gold_service_matching
    .filter(F.col("recommendation_rank") == 1)
    .select(
        "requirement_id",

        F.col("service_id")
        .alias("recommended_service_id"),

        F.col("service_name")
        .alias("recommended_service"),

        F.col("match_score")
        .alias("service_match_score")
    )
)

best_project = (
    gold_project_matching
    .filter(F.col("recommendation_rank") == 1)
    .select(
        "requirement_id",

        F.col("project_id")
        .alias("reference_project_id"),

        F.col("project_name")
        .alias("reference_project"),

        F.col("project_cost_inr")
        .alias("reference_project_cost_inr"),

        F.col("duration_months")
        .alias("reference_duration_months"),

        F.col("team_size")
        .alias("reference_team_size"),

        F.col("project_status")
        .alias("reference_project_status"),

        F.col("match_score")
        .alias("project_match_score")
    )
)

best_case = (
    gold_case_study_matching
    .filter(F.col("recommendation_rank") == 1)
    .select(
        "requirement_id",
        "case_id",

        F.col("solution_name")
        .alias("reference_case_study"),

        F.col("outcome")
        .alias("reference_case_outcome"),

        F.col("match_score")
        .alias("case_match_score")
    )
)

best_solution = (
    gold_solution_matching
    .filter(F.col("recommendation_rank") == 1)
    .select(
        "requirement_id",
        "template_id",
        "recommended_solution",
        "architecture",
        "expected_deliverables",
        "recommended_team",

        F.col("match_score")
        .alias("solution_match_score")
    )
)

gold_presales_recommendations = (
    gold_requirement_enrichment.select(
        "requirement_id",
        "industry",
        "company_size",
        "client_requirement",
        "budget_range",
        "timeline_months",
        "use_cases",
        "requested_technologies",
        "matched_technologies",
        "missing_technologies",
        "technology_coverage_percent",
        "industry_experience_status"
    )

    .join(best_service, "requirement_id", "left")
    .join(best_project, "requirement_id", "left")
    .join(best_case, "requirement_id", "left")
    .join(best_solution, "requirement_id", "left")

    .withColumn(
        "overall_match_score",
        F.round(
            F.col("service_match_score") * 0.30
            + F.col("project_match_score") * 0.25
            + F.col("case_match_score") * 0.20
            + F.col("solution_match_score") * 0.25,
            2
        )
    )

    .withColumn(
        "match_level",
        F.when(
            F.col("overall_match_score") >= 75,
            "HIGH"
        ).when(
            F.col("overall_match_score") >= 50,
            "MEDIUM"
        ).otherwise("LOW")
    )

    .withColumn(
        "recommendation_status",
        F.when(
            (F.col("overall_match_score") < 50)
            |
            (F.col("solution_match_score") == 0)
            |
            (F.col("service_match_score") == 0)
            |
            (F.size("missing_technologies") > 0),
            "MANUAL_REVIEW_REQUIRED"
        ).otherwise("CANDIDATE_FOR_PRESALES_REVIEW")
    )

    .withColumn(
        "budget_feasibility_status",
        F.lit("NOT_EVALUATED")
    )
)

gold_dataframes["presales_recommendations"] = (
    gold_presales_recommendations
)

display(
    gold_presales_recommendations.select(
        "requirement_id",
        "industry",
        "recommended_service",
        "reference_project",
        "recommended_solution",
        "overall_match_score",
        "match_level",
        "recommendation_status"
    )
)

assert gold_presales_recommendations.count() == 20

print("Consolidated Recommendations: 20")
print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 21: GOLD BUSINESS KPI ANALYSIS
# ==========================================

recommendations = gold_dataframes[
    "presales_recommendations"
]

recommendation_distribution = (
    recommendations
    .groupBy(
        "match_level",
        "recommendation_status"
    )
    .agg(
        F.count("*").alias("requirements"),

        F.round(
            F.avg("overall_match_score"),
            2
        ).alias("avg_match_score")
    )
)

display(recommendation_distribution)

business_kpis = recommendations.agg(

    F.count("*")
    .alias("total_requirements"),

    F.round(F.avg("overall_match_score"), 2)
    .alias("average_match_score"),

    F.max("overall_match_score")
    .alias("highest_match_score"),

    F.min("overall_match_score")
    .alias("lowest_match_score"),

    F.sum(
        F.when(F.col("match_level") == "HIGH", 1)
        .otherwise(0)
    ).alias("high_matches"),

    F.sum(
        F.when(F.col("match_level") == "MEDIUM", 1)
        .otherwise(0)
    ).alias("medium_matches"),

    F.sum(
        F.when(F.col("match_level") == "LOW", 1)
        .otherwise(0)
    ).alias("low_matches"),

    F.sum(
        F.when(
            F.col("recommendation_status")
            == "MANUAL_REVIEW_REQUIRED",
            1
        ).otherwise(0)
    ).alias("manual_review_required")
)

display(business_kpis)

print("Business KPI analysis completed.")
print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 22: GOLD METADATA ENRICHMENT
# ==========================================

GOLD_METADATA_COLUMNS = [
    "_gold_batch_id",
    "_gold_processed_at",
    "_source_silver_batch_id",
    "_data_layer"
]

assert set(gold_dataframes) == set(GOLD_DATASETS)

for name, df in gold_dataframes.items():

    gold_dataframes[name] = (
        df
        .withColumn(
            "_gold_batch_id",
            F.lit(GOLD_BATCH_ID)
        )
        .withColumn(
            "_gold_processed_at",
            F.lit(GOLD_TIMESTAMP).cast("timestamp")
        )
        .withColumn(
            "_source_silver_batch_id",
            F.lit(SOURCE_SILVER_BATCH_ID)
        )
        .withColumn(
            "_data_layer",
            F.lit("GOLD")
        )
    )

display(
    gold_dataframes["presales_recommendations"]
    .select(*GOLD_METADATA_COLUMNS)
    .limit(5)
)

print("Gold Datasets Enriched:", len(gold_dataframes))

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 23: GOLD PRE-WRITE VALIDATION
# ==========================================

GOLD_KEYS = {
    "industry_analytics": ["industry_key"],

    "service_analytics": ["service_category"],

    "technology_coverage": [
        "technology_id",
        "technology_key"
    ],

    "requirement_enrichment": ["requirement_id"],

    "service_matching": [
        "requirement_id",
        "service_id"
    ],

    "project_matching": [
        "requirement_id",
        "project_id"
    ],

    "case_study_matching": [
        "requirement_id",
        "case_id"
    ],

    "solution_matching": [
        "requirement_id",
        "template_id"
    ],

    "presales_recommendations": ["requirement_id"]
}

MATCHING_DATASETS = [
    "service_matching",
    "project_matching",
    "case_study_matching",
    "solution_matching"
]

requirement_count = EXPECTED_COUNTS[
    "client_requirements"
]

GOLD_EXPECTED_COUNTS = {
    "industry_analytics":
        projects.select("industry_key").distinct().count(),

    "service_analytics":
        projects.select("service_category").distinct().count(),

    "technology_coverage":
        technology_catalog.count(),

    "requirement_enrichment": requirement_count,

    "service_matching": requirement_count * TOP_N,

    "project_matching": requirement_count * TOP_N,

    "case_study_matching": requirement_count * TOP_N,

    "solution_matching": requirement_count * TOP_N,

    "presales_recommendations": requirement_count
}

def validate_gold_dataset(name, df):

    keys = GOLD_KEYS[name]

    actual = df.count()
    expected = GOLD_EXPECTED_COUNTS[name]

    invalid_condition = F.lit(False)

    for key in keys:

        invalid_condition = (
            invalid_condition
            | F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

    invalid_keys = df.filter(
        invalid_condition
    ).count()

    duplicate_keys = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    invalid_scores = 0

    for column in ["match_score", "overall_match_score"]:

        if column in df.columns:

            invalid_scores += df.filter(
                F.col(column).isNull()
                | F.isnan(column)
                | ~F.col(column).between(0, 100)
            ).count()

    invalid_ranks = 0

    if name in MATCHING_DATASETS:

        invalid_ranks = (
            df.groupBy("requirement_id")
            .agg(
                F.count("*").alias("rows"),
                F.countDistinct("recommendation_rank")
                .alias("unique_ranks"),
                F.min("recommendation_rank").alias("min_rank"),
                F.max("recommendation_rank").alias("max_rank")
            )
            .filter(
                (F.col("rows") != TOP_N)
                | (F.col("unique_ranks") != TOP_N)
                | (F.col("min_rank") != 1)
                | (F.col("max_rank") != TOP_N)
            )
            .count()
        )

    passed = (
        actual == expected
        and actual > 0
        and invalid_keys == 0
        and duplicate_keys == 0
        and invalid_scores == 0
        and invalid_ranks == 0
    )

    return {
        "dataset": name,
        "expected_records": expected,
        "actual_records": actual,
        "invalid_keys": invalid_keys,
        "duplicate_keys": duplicate_keys,
        "invalid_scores": invalid_scores,
        "invalid_ranks": invalid_ranks,
        "status": "PASS" if passed else "FAIL"
    }


prewrite_report = [
    validate_gold_dataset(name, df)
    for name, df in gold_dataframes.items()
]

display(spark.createDataFrame(prewrite_report))

assert all(
    item["status"] == "PASS"
    for item in prewrite_report
), "Gold pre-write validation failed"

print("Validated Gold Datasets:", len(prewrite_report))

print("\nSTATUS: PASS")

# COMMAND ----------

existing_targets = [t for t in GOLD_TABLES.values() if spark.catalog.tableExists(t)]

skip_existing = bool(existing_targets) and not ALLOW_SNAPSHOT_REBUILD

if skip_existing:
    print("Existing gold tables found; preserving them (ALLOW_SNAPSHOT_REBUILD is False).")
    print("Writes will be skipped to avoid duplicate appends.")

# ==========================================
# CELL 24: GOLD DELTA TABLE CREATION
# ==========================================

assert len(prewrite_report) == len(GOLD_DATASETS)

assert all(
    item["status"] == "PASS"
    for item in prewrite_report
)

gold_write_report = []

for name, df in gold_dataframes.items():

    table_name = GOLD_TABLES[name]

    if skip_existing:

        gold_write_report.append({
            "dataset": name,
            "table_name": table_name,
            "status": "SKIPPED",
            "details": "Table already exists; write skipped to preserve existing data"
        })

        continue

    try:

        (
            df.write
            .format("delta")
            # "errorifexists" is unsupported on this compute;
            # the guard above already ensures targets don't exist.
            .mode("overwrite" if ALLOW_SNAPSHOT_REBUILD else "append")
            .option("overwriteSchema", "true")
            .saveAsTable(table_name)
        )

        gold_write_report.append({
            "dataset": name,
            "table_name": table_name,
            "status": "PASS",
            "details": "Delta table written"
        })

        print("CREATED:", table_name)

    except Exception as error:

        gold_write_report.append({
            "dataset": name,
            "table_name": table_name,
            "status": "FAIL",
            "details": str(error)
        })

        print("FAILED:", table_name)

display(spark.createDataFrame(gold_write_report))

failed_writes = [
    item
    for item in gold_write_report
    if item["status"] == "FAIL"
]

assert not failed_writes, failed_writes

if skip_existing:
    print("Gold tables already exist; no tables were modified.")
    print("\nSTATUS: PASS (existing tables preserved)")
else:
    print("Created Gold Tables:", len(gold_write_report))
    print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 25: GOLD TABLE VALIDATION
# ==========================================

gold_validation_report = []

for name, table_name in GOLD_TABLES.items():

    df = spark.table(table_name)

    result = validate_gold_dataset(name, df)

    table_format = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()["format"]

    metadata_valid = all(
        column in df.columns
        for column in GOLD_METADATA_COLUMNS
    )

    if skip_existing:

        # Tables preserved from an earlier run; validate a single
        # consistent gold batch instead of this run's batch ID.
        gold_batch_mismatch = (
            df.select("_gold_batch_id")
            .distinct()
            .count() - 1
        )

    else:

        gold_batch_mismatch = df.filter(
            ~F.col("_gold_batch_id").eqNullSafe(
                F.lit(GOLD_BATCH_ID)
            )
        ).count()

    invalid_metadata = df.filter(

        ~F.col("_source_silver_batch_id").eqNullSafe(
            F.lit(SOURCE_SILVER_BATCH_ID)
        )

        |

        ~F.col("_data_layer").eqNullSafe(
            F.lit("GOLD")
        )

        |

        F.col("_gold_processed_at").isNull()

    ).count() + gold_batch_mismatch

    result["table_format"] = table_format
    result["metadata_valid"] = metadata_valid
    result["invalid_metadata"] = invalid_metadata

    result["status"] = (
        "PASS"
        if result["status"] == "PASS"
        and table_format == "delta"
        and metadata_valid
        and invalid_metadata == 0
        else "FAIL"
    )

    gold_validation_report.append(result)

display(spark.createDataFrame(gold_validation_report))

failed_tables = [
    item
    for item in gold_validation_report
    if item["status"] == "FAIL"
]

assert not failed_tables, failed_tables

print("Total Gold Tables:", len(gold_validation_report))
print("Passed Tables:", len(gold_validation_report))
print("Failed Tables:", len(failed_tables))

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 26: GOLD AUDIT PERSISTENCE
# ==========================================

assert len(gold_validation_report) == len(GOLD_DATASETS)

gold_audit_records = []

for item in gold_validation_report:

    name = item["dataset"]

    gold_audit_records.append({
        "batch_id": GOLD_BATCH_ID,

        "source_silver_batch_id":
            SOURCE_SILVER_BATCH_ID,

        "dataset": name,

        "gold_table": GOLD_TABLES[name],

        "expected_records":
            item["expected_records"],

        "actual_records":
            item["actual_records"],

        "table_format":
            item["table_format"],

        "status":
            item["status"],

        "processed_at":
            GOLD_TIMESTAMP
    })

audit_schema = T.StructType([
    T.StructField("batch_id", T.StringType(), False),

    T.StructField(
        "source_silver_batch_id",
        T.StringType(),
        False
    ),

    T.StructField("dataset", T.StringType(), False),
    T.StructField("gold_table", T.StringType(), False),

    T.StructField(
        "expected_records",
        T.LongType(),
        False
    ),

    T.StructField(
        "actual_records",
        T.LongType(),
        False
    ),

    T.StructField("table_format", T.StringType(), False),
    T.StructField("status", T.StringType(), False),

    T.StructField(
        "processed_at",
        T.TimestampType(),
        False
    )
])

gold_audit_df = spark.createDataFrame(
    gold_audit_records,
    schema=audit_schema
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_AUDIT_TABLE} (
    batch_id STRING,
    source_silver_batch_id STRING,
    dataset STRING,
    gold_table STRING,
    expected_records BIGINT,
    actual_records BIGINT,
    table_format STRING,
    status STRING,
    processed_at TIMESTAMP
)
USING DELTA
""")

gold_audit_df.createOrReplaceTempView(
    "current_gold_audit_source"
)

spark.sql(f"""
MERGE INTO {GOLD_AUDIT_TABLE} AS target

USING current_gold_audit_source AS source

ON target.batch_id = source.batch_id
AND target.dataset = source.dataset

WHEN MATCHED THEN UPDATE SET *

WHEN NOT MATCHED THEN INSERT *
""")

current_gold_audit = (
    spark.table(GOLD_AUDIT_TABLE)
    .filter(
        F.col("batch_id") == GOLD_BATCH_ID
    )
)

display(current_gold_audit)

assert current_gold_audit.count() == len(GOLD_DATASETS)

print("Audit Records:", current_gold_audit.count())
print("Gold Audit Persistence: VERIFIED")

print("\nSTATUS: PASS")

# COMMAND ----------

# ==========================================
# CELL 27: FINAL GOLD LAYER VALIDATION
# ==========================================

current_gold_audit = (
    spark.table(GOLD_AUDIT_TABLE)
    .filter(
        F.col("batch_id") == GOLD_BATCH_ID
    )
)

audit_rows = current_gold_audit.collect()

audit_records = len(audit_rows)

passed_audits = sum(
    row["status"] == "PASS"
    for row in audit_rows
)

failed_audits = audit_records - passed_audits

recommendations = spark.table(
    GOLD_TABLES["presales_recommendations"]
)

source_requirements = (
    silver_dataframes["client_requirements"]
    .select("requirement_id")
)

gold_requirements = recommendations.select(
    "requirement_id"
)

missing_requirements = (
    source_requirements
    .join(
        gold_requirements,
        "requirement_id",
        "left_anti"
    )
    .count()
)

unexpected_requirements = (
    gold_requirements
    .join(
        source_requirements,
        "requirement_id",
        "left_anti"
    )
    .count()
)

invalid_recommendations = recommendations.filter(
    F.col("overall_match_score").isNull()
    |
    F.isnan("overall_match_score")
    |
    ~F.col("overall_match_score").between(0, 100)
    |
    F.col("recommended_service_id").isNull()
    |
    F.col("reference_project_id").isNull()
    |
    F.col("case_id").isNull()
    |
    F.col("template_id").isNull()
).count()

industry_total = (
    spark.table(GOLD_TABLES["industry_analytics"])
    .agg(F.sum("total_projects").alias("total"))
    .first()["total"]
)

service_total = (
    spark.table(GOLD_TABLES["service_analytics"])
    .agg(F.sum("total_projects").alias("total"))
    .first()["total"]
)

audit_reconciliation = (
    audit_records == len(GOLD_DATASETS)

    and {
        row["dataset"] for row in audit_rows
    } == set(GOLD_DATASETS)

    and all(
        row["actual_records"]
        == GOLD_EXPECTED_COUNTS[row["dataset"]]

        and row["expected_records"]
        == GOLD_EXPECTED_COUNTS[row["dataset"]]

        and row["source_silver_batch_id"]
        == SOURCE_SILVER_BATCH_ID

        and row["table_format"] == "delta"

        for row in audit_rows
    )
)

matching_reference_checks = []

matching_sources = {
    "service_matching": (
        "company_services", "service_id"
    ),

    "project_matching": (
        "project_history", "project_id"
    ),

    "case_study_matching": (
        "case_studies", "case_id"
    ),

    "solution_matching": (
        "solution_templates", "template_id"
    )
}

for name, (source_name, key) in matching_sources.items():

    df = spark.table(GOLD_TABLES[name])

    orphan_candidates = (
        df.select(key).distinct()
        .join(
            silver_dataframes[source_name].select(key),
            key,
            "left_anti"
        )
        .count()
    )

    missing_clients = (
        source_requirements
        .join(
            df.select("requirement_id").distinct(),
            "requirement_id",
            "left_anti"
        )
        .count()
    )

    unknown_clients = (
        df.select("requirement_id").distinct()
        .join(
            source_requirements,
            "requirement_id",
            "left_anti"
        )
        .count()
    )

    matching_reference_checks.append(
        orphan_candidates == 0
        and missing_clients == 0
        and unknown_clients == 0
    )

final_checks = {

    "Silver Source Availability":
        len(silver_dataframes) == 6,

    "Silver Record Reconciliation":
        sum(
            item["actual_records"]
            for item in silver_load_report
        ) == 175,

    "Numeric Conversion":
        all(
            item["status"] == "PASS"
            for item in numeric_report
        ),

    "Business Rules":
        all(
            item["status"] == "PASS"
            for item in business_rule_report
        ),

    "Gold Table Creation":
        len(gold_write_report) == len(GOLD_DATASETS)
        and all(
            item["status"] != "FAIL"
            for item in gold_write_report
        ),

    "Gold Table Validation":
        len(gold_validation_report) == len(GOLD_DATASETS)
        and not failed_tables,

    "Industry Aggregation Reconciliation":
        industry_total == EXPECTED_COUNTS["project_history"],

    "Service Aggregation Reconciliation":
        service_total == EXPECTED_COUNTS["project_history"],

    "Requirement Coverage":
        missing_requirements == 0
        and unexpected_requirements == 0
        and recommendations.count() == requirement_count,

    "Matching Reference Integrity":
        all(matching_reference_checks),

    "Recommendation Score Integrity":
        invalid_recommendations == 0,

    "Gold Audit Reconciliation":
        audit_reconciliation,

    "Gold Audit Status":
        failed_audits == 0
        and passed_audits == len(GOLD_DATASETS)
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
    item
    for item in final_report
    if item["status"] == "FAIL"
]

print("=" * 60)
print("DATAPATTERN AI PRE-SALES AGENT")
print("FINAL GOLD LAYER VALIDATION")
print("=" * 60)

print("Source Silver Tables:", len(silver_dataframes))

print(
    "Source Silver Records:",
    sum(r["actual_records"] for r in silver_load_report)
)

print("Gold Business Tables:", len(GOLD_TABLES))

print(
    "Total Gold Business Records:",
    sum(
        item["actual_records"]
        for item in gold_validation_report
    )
)

print("Client Recommendations:", recommendations.count())

print("Audit Records:", audit_records)
print("Passed Audits:", passed_audits)
print("Failed Audits:", failed_audits)

print("Total Checks:", len(final_report))
print("Passed Checks:", len(final_report) - len(failed_checks))
print("Failed Checks:", len(failed_checks))

print("Gold Batch ID:", GOLD_BATCH_ID)

if not failed_checks:

    NOTEBOOK_05_STATUS = "COMPLETED"

    print("\nSTATUS:", NOTEBOOK_05_STATUS)

    print(
        "READY FOR NOTEBOOK 06 - AI KNOWLEDGE BASE"
    )

else:

    NOTEBOOK_05_STATUS = "BLOCKED"

    print("\nSTATUS:", NOTEBOOK_05_STATUS)

    for item in failed_checks:
        print(item["component"], ": FAIL")

assert not failed_checks, "Gold Layer validation blocked"

# COMMAND ----------

# ==========================================
# GOLD TABLE CREATION DIAGNOSTICS
# ==========================================

print("Expected Gold Tables:", len(GOLD_DATASETS))
print("Write Report Records:", len(gold_write_report))
print("Failed Writes:", failed_writes)

display(spark.createDataFrame(gold_write_report))

table_creation_report = []

for name, table_name in GOLD_TABLES.items():

    exists = spark.catalog.tableExists(table_name)

    table_creation_report.append({
        "dataset": name,
        "table_name": table_name,
        "exists": exists,
        "status": "PASS" if exists else "FAIL"
    })

display(spark.createDataFrame(table_creation_report))

# COMMAND ----------

# ==========================================
# GOLD TABLE CREATION RECOVERY VALIDATION
# ==========================================

gold_creation_report = []

for name, table_name in GOLD_TABLES.items():

    try:

        exists = spark.catalog.tableExists(table_name)

        assert exists, "Table does not exist"

        df = spark.table(table_name)

        actual_records = df.count()

        expected_records = GOLD_EXPECTED_COUNTS[name]

        table_format = spark.sql(
            f"DESCRIBE DETAIL {table_name}"
        ).first()["format"]

        if skip_existing:

            # Tables preserved from an earlier run; validate a single
            # consistent gold batch instead of this run's batch ID.
            invalid_batch_records = (
                df.select("_gold_batch_id")
                .distinct()
                .count() - 1
            )

        else:

            invalid_batch_records = df.filter(
                ~F.col("_gold_batch_id").eqNullSafe(
                    F.lit(GOLD_BATCH_ID)
                )
            ).count()

        passed = (
            exists
            and actual_records == expected_records
            and table_format == "delta"
            and invalid_batch_records == 0
        )

        gold_creation_report.append({
            "dataset": name,
            "table_name": table_name,
            "actual_records": actual_records,
            "expected_records": expected_records,
            "table_format": table_format,
            "invalid_batch_records": invalid_batch_records,
            "status": "PASS" if passed else "FAIL",
            "details": "Persisted table verified"
        })

    except Exception as error:

        gold_creation_report.append({
            "dataset": name,
            "table_name": table_name,
            "actual_records": -1,
            "expected_records": GOLD_EXPECTED_COUNTS[name],
            "table_format": "UNKNOWN",
            "invalid_batch_records": -1,
            "status": "FAIL",
            "details": str(error)
        })

display(spark.createDataFrame(gold_creation_report))

GOLD_CREATION_VERIFIED = (
    len(gold_creation_report) == len(GOLD_DATASETS)
    and all(
        item["status"] == "PASS"
        for item in gold_creation_report
    )
)

print("=" * 60)
print("GOLD TABLE CREATION VERIFICATION")
print("=" * 60)

print("Expected Tables:", len(GOLD_DATASETS))

print(
    "Verified Tables:",
    sum(
        item["status"] == "PASS"
        for item in gold_creation_report
    )
)

print(
    "Failed Tables:",
    sum(
        item["status"] == "FAIL"
        for item in gold_creation_report
    )
)

print(
    "STATUS:",
    "PASS" if GOLD_CREATION_VERIFIED else "FAIL"
)

assert GOLD_CREATION_VERIFIED, (
    "Gold table creation verification failed"
)

# COMMAND ----------

print("PHASE 3 GOLD VALIDATED")
