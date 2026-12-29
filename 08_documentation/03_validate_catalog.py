# Databricks notebook source
for camada in ["bronze", "silver", "gold"]:

    print(f"\n===== WORKSPACE.{camada.upper()} =====")

    tabelas = spark.sql(
        f"SHOW TABLES IN workspace.{camada}"
    )

    display(tabelas)

# COMMAND ----------

