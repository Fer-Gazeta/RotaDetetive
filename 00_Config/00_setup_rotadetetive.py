# Databricks notebook source
# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.bronze
# MAGIC COMMENT 'Camada de dados brutos do Projeto RotaDetetive';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.silver
# MAGIC COMMENT 'Camada de dados tratados, tranformados e normalizados';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold
# MAGIC COMMENT 'Camada de dados analíticos e indicadores';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC workspace.bronze.landing
# MAGIC COMMENT 'Volume para dados brutos do Projeto RotaDetetive';

# COMMAND ----------

volume_path =  "/Volumes/workspace/bronze/landing/"

files = dbutils.fs.ls(volume_path)

print("Volume acessível!")
print(f"Caminho: {volume_path}")
print(f"Arquivos encontrados: {len(files)}")

# COMMAND ----------

