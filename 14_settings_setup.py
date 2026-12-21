# Databricks notebook source
spark.sql('''CREATE TABLE IF NOT EXISTS workspace.presales.app_user_settings (
 email STRING NOT NULL, default_page STRING, default_industry STRING,
 trend_granularity STRING, timezone STRING, updated_at TIMESTAMP
) USING DELTA''')
display(spark.sql('DESCRIBE TABLE workspace.presales.app_user_settings'))
print('PHASE 14 SETTINGS FOUNDATION READY')
