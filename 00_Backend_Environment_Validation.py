# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 1 — Backend Environment Validation
# MAGIC Run cells in order. No existing tables or schemas are deleted.

# COMMAND ----------

print('DataPattern AI Presales Agent — Phase 1')
display(spark.sql('SELECT current_user() AS current_user'))

# COMMAND ----------

display(spark.sql('SHOW CATALOGS'))

# COMMAND ----------

CATALOG = 'agent-presales'
SCHEMA = 'presales_agent'
VOLUME = 'presales'
# Avoid requiring CREATE CATALOG permission if catalog already exists.
if CATALOG not in [r[0] for r in spark.sql('SHOW CATALOGS').collect()]:
    spark.sql(f'CREATE CATALOG IF NOT EXISTS `{CATALOG}`')
spark.sql(f'CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`')
spark.sql(f'USE CATALOG `{CATALOG}`')
spark.sql(f'USE SCHEMA `{SCHEMA}`')
print('Catalog:', CATALOG)
print('Schema:', SCHEMA)

# COMMAND ----------

tables_df = spark.sql(f'SHOW TABLES IN `{CATALOG}`.`{SCHEMA}`')
display(tables_df)
print('Total tables:', tables_df.count())

# COMMAND ----------

spark.sql(f'CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{VOLUME}`')
VOLUME_PATH = f'/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}'
print('Volume path:', VOLUME_PATH)

# COMMAND ----------

display(spark.sql(f'SHOW VOLUMES IN `{CATALOG}`.`{SCHEMA}`'))
display(dbutils.fs.ls(VOLUME_PATH))

# COMMAND ----------

import uuid
TEST_TABLE = f'`{CATALOG}`.`{SCHEMA}`.`backend_validation_test`'
spark.sql(f'''CREATE TABLE IF NOT EXISTS {TEST_TABLE} (
    test_id STRING, test_name STRING, status STRING, tested_at TIMESTAMP
) USING DELTA''')
test_id = str(uuid.uuid4())
spark.sql(f'''INSERT INTO {TEST_TABLE} VALUES (
    '{test_id}', 'Database Connectivity', 'PASSED', current_timestamp()
)''')
result = spark.sql(f"SELECT * FROM {TEST_TABLE} WHERE test_id = '{test_id}'")
assert result.count() == 1, 'Database read/write validation failed'
display(result)

# COMMAND ----------

display(spark.sql('''SELECT current_catalog() AS catalog,
    current_schema() AS schema, current_user() AS authenticated_user,
    current_timestamp() AS validated_at'''))
print('ENVIRONMENT VALIDATION COMPLETED — if all preceding cells passed')
