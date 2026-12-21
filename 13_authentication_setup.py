# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 13 — Access control setup (run as workspace administrator)
# COMMAND ----------
dbutils.widgets.text('admin_email','')
admin = dbutils.widgets.get('admin_email').strip().lower()
if not admin or '@' not in admin: raise ValueError('Enter your actual Databricks sign-in email in admin_email.')
# COMMAND ----------
spark.sql('''CREATE TABLE IF NOT EXISTS workspace.presales.app_users (
 email STRING NOT NULL, role STRING NOT NULL, active BOOLEAN NOT NULL, created_at TIMESTAMP
) USING DELTA''')
spark.sql('''CREATE TABLE IF NOT EXISTS workspace.presales.app_audit (
 email STRING, event STRING, event_at TIMESTAMP
) USING DELTA''')
# COMMAND ----------
spark.sql('''MERGE INTO workspace.presales.app_users t USING (SELECT :email AS email) s
ON t.email=s.email WHEN NOT MATCHED THEN INSERT (email,role,active,created_at)
VALUES(s.email,'admin',true,current_timestamp())''',args={'email':admin})
display(spark.sql('SELECT email,role,active FROM workspace.presales.app_users'))
print('PHASE 13 ACCESS TABLES READY — deploy and test app next')
