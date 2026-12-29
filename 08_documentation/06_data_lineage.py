# Databricks notebook source
linhagem = [
    ("API_IBGE", "BRONZE", "brz_municipios"),
    ("API_OSRM", "BRONZE", "brz_rotas"),
    ("API_OPENMETEO", "BRONZE", "brz_clima"),

    ("brz_municipios", "SILVER", "slv_municipios"),
    ("brz_rotas", "SILVER", "slv_rotas"),
    ("brz_clima", "SILVER", "slv_clima_horario"),

    ("slv_municipios", "GOLD", "dim_municipio"),
    ("slv_clima_horario", "GOLD", "dim_data"),
    ("slv_rotas + slv_clima_horario", "GOLD", "fato_rota_clima"),

    ("fato_rota_clima", "GOLD", "agg_ranking_rotas"),
    ("slv_clima_horario", "GOLD", "agg_clima_municipio"),
    ("slv_clima_horario", "GOLD", "agg_clima_diario"),

    ("DATA_QUALITY", "GOLD", "audit_qualidade"),
    ("audit_qualidade", "GOLD", "agg_quality_score")
]

df_linhagem = spark.createDataFrame(
    linhagem,
    ["origem", "camada_destino", "tabela_destino"]
)

display(df_linhagem)

# COMMAND ----------

# MAGIC %md
# MAGIC Salvando a Linhagem

# COMMAND ----------

df_linhagem.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.gold.documentation_lineage"
    )

print("Linhagem documentada com sucesso!")

# COMMAND ----------

# MAGIC %md
# MAGIC Consultando a linhagem

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.documentation_lineage
# MAGIC ORDER BY camada_destino, tabela_destino;

# COMMAND ----------

