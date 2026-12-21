# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 2 — Centralized Configuration and Catalog Setup
# MAGIC Run after Phase 1. Missing source datasets are reported, not fabricated.

# COMMAND ----------

import json
from datetime import datetime, timezone
CATALOG_NAME = 'agent-presales'
SCHEMA_NAME = 'presales_agent'
VOLUME_NAME = 'presales'
APP_SCHEMA = 'application'
TABLE_NAMESPACE = f'`{CATALOG_NAME}`.`{SCHEMA_NAME}`'
BASE_PATH = f'/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}/'
EXPECTED_FILES = ['client_requirements.csv','company_services.csv','project_history.csv','case_studies.csv','technology_capabilities.csv','solution_templates.csv']

# COMMAND ----------

spark.sql(f'CREATE CATALOG IF NOT EXISTS `{CATALOG_NAME}`')
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {TABLE_NAMESPACE}')
spark.sql(f'CREATE VOLUME IF NOT EXISTS {TABLE_NAMESPACE}.`{VOLUME_NAME}`')
spark.sql(f'CREATE SCHEMA IF NOT EXISTS `{CATALOG_NAME}`.`{APP_SCHEMA}`')
for volume in ['proposal_documents','document_templates','client_uploads','configuration']:
    spark.sql(f'CREATE VOLUME IF NOT EXISTS `{CATALOG_NAME}`.`{APP_SCHEMA}`.`{volume}`')
spark.sql(f'USE CATALOG `{CATALOG_NAME}`')
spark.sql(f'USE SCHEMA `{SCHEMA_NAME}`')

# COMMAND ----------

config = {'project_name':'DataPattern AI Presales Agent','catalog':CATALOG_NAME,'schema':SCHEMA_NAME,'volume':VOLUME_NAME,'base_path':BASE_PATH,'application_schema':APP_SCHEMA,'expected_files':EXPECTED_FILES,'proposal_documents_path':f'/Volumes/{CATALOG_NAME}/{APP_SCHEMA}/proposal_documents/','document_templates_path':f'/Volumes/{CATALOG_NAME}/{APP_SCHEMA}/document_templates/','client_uploads_path':f'/Volumes/{CATALOG_NAME}/{APP_SCHEMA}/client_uploads/'}
config_path = f'/Volumes/{CATALOG_NAME}/{APP_SCHEMA}/configuration/project_config.json'
# Preserve existing configuration; stop on mismatch instead of overwriting.
existing = {f.name for f in dbutils.fs.ls(config_path.rsplit('/',1)[0])}
if 'project_config.json' not in existing:
    dbutils.fs.put(config_path,json.dumps(config,indent=2),False)
loaded = json.loads(dbutils.fs.head(config_path,65536))
assert loaded == config, 'Existing configuration differs; review before changing it.'
print('Shared configuration validated:',config_path)

# COMMAND ----------

files = {f.name:f.size for f in dbutils.fs.ls(BASE_PATH) if not f.isDir()}
records = [(name, int(files.get(name,0)), 'MISSING' if name not in files else 'EMPTY' if files[name]==0 else 'AVAILABLE') for name in EXPECTED_FILES]
display(spark.createDataFrame(records,'dataset STRING, size_bytes LONG, status STRING'))
missing = [r[0] for r in records if r[2]!='AVAILABLE']

# COMMAND ----------

import importlib.util
modules = ['pandas','numpy','sklearn','databricks.sdk','openai','pydantic','sentence_transformers','rank_bm25','reportlab','docx','streamlit','databricks.sql']
results=[]
for module in modules:
    try:
        available = importlib.util.find_spec(module) is not None
    except (ImportError,ModuleNotFoundError,ValueError):
        available=False
    results.append((module,'AVAILABLE' if available else 'NOT FOUND'))
display(spark.createDataFrame(results,'module STRING, status STRING'))
print('Package discovery only; imports and endpoint access are not yet validated.')

# COMMAND ----------

display(spark.sql(f'SHOW TABLES IN {TABLE_NAMESPACE}'))
display(spark.sql(f'SHOW VOLUMES IN `{CATALOG_NAME}`.`{APP_SCHEMA}`'))

# COMMAND ----------

# MAGIC %md
# MAGIC Future notebooks can load the shared configuration with json.loads(dbutils.fs.head(config_path, 65536)). Existing notebooks remain unchanged until refactored.

# COMMAND ----------

assert spark.sql('SELECT current_catalog(), current_schema()').first()[0] == CATALOG_NAME
assert spark.sql('SELECT current_schema()').first()[0] == SCHEMA_NAME
assert json.loads(dbutils.fs.head(config_path,65536)) == config
print('PHASE 2 CONFIGURATION VALIDATED')
if missing:
    print('DATA PIPELINE NOT READY — missing or empty datasets:',missing)
else:
    print('All six source files present and non-empty; content validation is next.')
print('Validated at:',datetime.now(timezone.utc).isoformat())
