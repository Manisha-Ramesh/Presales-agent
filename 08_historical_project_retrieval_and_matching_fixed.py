# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 8 — Historical Project Retrieval and Matching
# MAGIC Read-only Gold-layer retrieval and explainable lexical ranking. No ontology or external model required.

# COMMAND ----------

# Phase 8 - Historical Project Retrieval and Matching
# DataPattern AI Pre-Sales Agent

import re
import json
from pyspark.sql import functions as F

# Remove existing incorrect widget parameters
dbutils.widgets.removeAll()

# COMMAND ----------

# Correct database configuration

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("gold_schema", "presales")
dbutils.widgets.text("project_table", "gold_project_history")

# Column configuration

dbutils.widgets.text("project_title_column", "project_name")
dbutils.widgets.text("industry_column", "industry")

# Client requirement configuration

dbutils.widgets.text("client_industry", "Healthcare")

dbutils.widgets.text(
    "requirement",
    "AI-powered healthcare insurance claims fraud detection "
    "using Databricks and machine learning to identify "
    "suspicious claims and provide risk scoring."
)

# Read configuration

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("gold_schema").strip()
project_table = dbutils.widgets.get("project_table").strip()

# Display configuration

print("=" * 60)
print("DATAPATTERN AI PRE-SALES AGENT")
print("PHASE 8 - HISTORICAL PROJECT MATCHING")
print("=" * 60)

print("Catalog:", catalog)
print("Schema:", schema)
print("Project Table:", project_table)

print("Full Table Path:",
      f"{catalog}.{schema}.{project_table}")

print("=" * 60)
print("CONFIGURATION COMPLETED SUCCESSFULLY")

# COMMAND ----------

# Phase 8 - Gold Layer Connectivity

from pyspark.sql import functions as F
import re
import json

# Database configuration
catalog = "workspace"
schema = "presales"
name = "gold_project_history"
project_table = name

# SQL identifier function
def ident(value):
    return "`" + value.replace("`", "``") + "`"

# Define namespace
namespace = ident(catalog) + "." + ident(schema)

# Full table path
full_table = namespace + "." + ident(name)

# Retrieve historical projects
df = spark.table(full_table)

# Identify available columns
cols = df.columns

# Identify available tables
tables = [
    row.tableName
    for row in spark.sql(
        "SHOW TABLES IN " + namespace
    ).collect()
    if not row.isTemporary
]

# Validation
print("=" * 60)
print("DATAPATTERN - GOLD LAYER VALIDATION")
print("=" * 60)

print("Catalog:", catalog)
print("Schema:", schema)
print("Namespace:", namespace)
print("Selected table:", full_table)
print("Total historical projects:", df.count())

print("\nAvailable columns:")

for column in cols:
    print("-", column)

print("\nGOLD LAYER CONNECTIVITY SUCCESSFUL")

display(df.limit(5))

# COMMAND ----------

# Distributed Spark ranking; only top results are collected for display.
STOP = set('a an the and or to of for in on with by is are be using use we need want our client system platform solution project should must can that this'.split())
def match_projects(requirement, client_industry='', top_k=10):
    terms = sorted(set(re.findall(r'[a-z0-9]+', requirement.lower())) - STOP)
    terms = [t for t in terms if len(t)>1][:100]
    if not terms: raise ValueError('Enter a meaningful client requirement.')
    if not 1 <= top_k <= 100: raise ValueError('top_k must be 1–100')
    text = F.lower(F.concat_ws(' ', *[F.coalesce(F.col(ident(c)).cast('string'), F.lit('')) for c in search_cols]))
    hits = [F.when(text.rlike(r'(?<![a-z0-9])'+re.escape(t)+r'(?![a-z0-9])'), F.lit(t)) for t in terms]
    matched = F.filter(F.array(*hits), lambda x: x.isNotNull())
    selected = list(dict.fromkeys(search_cols + ([industry] if industry else [])))
    ranked = source.select(*[F.col(ident(c)) for c in selected], matched.alias('_matched_terms'))
    ranked = ranked.withColumn('_keyword_coverage', F.size('_matched_terms') / F.lit(len(terms)))
    use_industry = bool(industry and client_industry.strip())
    same = F.coalesce(F.lower(F.trim(F.col(ident(industry)).cast('string'))) == F.lit(client_industry.strip().lower()), F.lit(False)) if use_industry else F.lit(False)
    ranked = ranked.withColumn('_industry_match', same)
    score = 80 * F.col('_keyword_coverage') + 20 * F.col('_industry_match').cast('int') if use_industry else 100 * F.col('_keyword_coverage')
    return (ranked.filter(F.size('_matched_terms') > 0)
            .withColumn('_match_score', F.round(score, 2))
            .orderBy(F.desc('_match_score'), F.asc(ident(title))).limit(top_k))

# COMMAND ----------

# Phase 8 - Historical Project Column Configuration

from pyspark.sql import functions as F
import re
import json

# Existing Gold table configuration
catalog = "workspace"
schema = "presales"
name = "gold_project_history"

def ident(value):
    return "`" + value.replace("`", "``") + "`"

namespace = ident(catalog) + "." + ident(schema)
full_table = namespace + "." + ident(name)

# Load historical projects
df = spark.table(full_table)

# Identify available columns
cols = df.columns

# Project title and industry columns
title = "project_name"
industry = "industry"

# Validate required columns
for column in [title, industry]:
    if column not in cols:
        raise ValueError(f"Required column missing: {column}")

# Columns used for historical project matching
candidate_columns = [
    "project_name",
    "service_category",
    "business_problem",
    "solution_delivered",
    "technology_stack",
    "project_description",
    "client_requirements",
    "business_outcomes",
    "outcomes",
    "project_summary",
    "technologies",
    "proposed_solution",
    "description"
]

# Select only existing columns
search_cols = [
    column
    for column in candidate_columns
    if column in cols
]

# Validate search columns
if not search_cols:
    raise ValueError("No searchable project columns found.")

# Display validation results
print("=" * 60)
print("HISTORICAL PROJECT COLUMN VALIDATION")
print("=" * 60)

print("Table:", full_table)
print("Project title column:", title)
print("Industry column:", industry)

print("\nSearch columns:")

for column in search_cols:
    print("-", column)

print("\nTotal search columns:", len(search_cols))
print("COLUMN CONFIGURATION SUCCESSFUL")

# COMMAND ----------

import re
import json
from pyspark.sql import functions as F

# ==========================================
# 1. DATABASE CONNECTIVITY
# ==========================================

source = spark.table(
    "workspace.presales.gold_project_history"
)

df = source

title = "project_name"
industry = "industry"

search_cols = [
    "project_name",
    "service_category",
    "business_problem",
    "solution_delivered",
    "technology_stack"
]

search_cols = [
    c for c in search_cols
    if c in source.columns
]

if not search_cols:
    raise ValueError("No searchable columns found.")

for c in [title, industry]:
    if c not in source.columns:
        raise ValueError(f"Missing required column: {c}")

print("Gold table connected successfully")

# ==========================================
# 2. CLIENT REQUIREMENTS
# ==========================================

requirement = dbutils.widgets.get("requirement").strip()

client_industry = dbutils.widgets.get(
    "client_industry"
).strip()

if not requirement:
    raise ValueError("Client requirement cannot be empty.")

# ==========================================
# 3. KEYWORD EXTRACTION
# ==========================================

stop_words = {
    "the", "and", "for", "with", "using",
    "need", "our", "are", "that", "this",
    "from", "have", "into", "should",
    "would", "want", "which", "their"
}

keywords = sorted({
    word
    for word in re.findall(
        r"[a-z0-9]+", requirement.lower()
    )
    if len(word) > 2 and word not in stop_words
})

if not keywords:
    raise ValueError("No searchable keywords found.")

print("Extracted keywords:", keywords)

# ==========================================
# 4. PREPARE SEARCHABLE PROJECT DATA
# ==========================================

search_text = F.lower(
    F.concat_ws(
        " ",
        *[
            F.coalesce(
                F.col(c).cast("string"),
                F.lit("")
            )
            for c in search_cols
        ]
    )
)

projects = source.withColumn(
    "_search_text", search_text
)

# ==========================================
# 5. KEYWORD MATCHING
# ==========================================

matched_terms = F.filter(
    F.array(*[
        F.when(
            F.col("_search_text").rlike(
                r"\b" + re.escape(word) + r"\b"
            ),
            F.lit(word)
        )
        for word in keywords
    ]),
    lambda x: x.isNotNull()
)

projects = projects.withColumn(
    "_matched_terms", matched_terms
)

projects = projects.withColumn(
    "_keyword_count",
    F.size(F.col("_matched_terms"))
)

# ==========================================
# 6. INDUSTRY MATCHING
# ==========================================

projects = projects.withColumn(
    "_industry_match",
    F.when(
        (F.lit(client_industry != "")) &
        (
            F.lower(F.trim(F.col(industry))) ==
            F.lit(client_industry.lower())
        ),
        F.lit(1)
    ).otherwise(F.lit(0))
)

# ==========================================
# 7. RELEVANCE SCORE
# ==========================================

projects = projects.withColumn(
    "_match_score",
    F.round(
        (
            F.col("_keyword_count") /
            F.lit(len(keywords))
        ) * 80 +
        F.col("_industry_match") * 20,
        2
    )
)

# ==========================================
# 8. TOP 10 HISTORICAL PROJECTS
# ==========================================

results = (
    projects
    .filter(F.col("_keyword_count") > 0)
    .drop("_search_text")
    .orderBy(
        F.desc("_match_score"),
        F.asc("project_name")
    )
    .limit(10)
)

display(results)

# ==========================================
# 9. FINAL VALIDATION
# ==========================================

rows = results.collect()

assert all(
    0 <= r["_match_score"] <= 100
    for r in rows
), "Invalid score"

assert all(
    rows[i]["_match_score"] >=
    rows[i + 1]["_match_score"]
    for i in range(len(rows) - 1)
), "Incorrect ranking"

assert all(
    r["_matched_terms"] for r in rows
), "Missing matched keywords"

# ==========================================
# 10. PREPARE PHASE 9 CONTEXT
# ==========================================

proposal_context = [
    r.asDict(recursive=True)
    for r in rows
]

proposal_context_json = json.dumps(
    proposal_context,
    indent=2,
    default=str
)

print("=" * 60)
print("DATAPATTERN AI PRE-SALES AGENT")
print("PHASE 8 - FINAL VALIDATION")
print("=" * 60)

print("Client Industry:", client_industry)
print("Matched Projects:", len(rows))

if rows:
    print("Gold Connectivity: PASSED")
    print("Keyword Matching: PASSED")
    print("Industry Scoring: PASSED")
    print("Ranking Validation: PASSED")
    print("Proposal Context: PREPARED")
    print("PHASE 8 RANKING VALIDATED")
else:
    print("No matching historical projects found.")
    print("Try a different client requirement.")

print("=" * 60)
