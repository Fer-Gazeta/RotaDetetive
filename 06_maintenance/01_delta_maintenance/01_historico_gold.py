# Databricks notebook source
from pyspark.sql import functions as F

TABELA = "workspace.gold.fato_rota_clima"

historico = spark.sql(f"""
    DESCRIBE HISTORY {TABELA}
""")

display(historico)

# COMMAND ----------

