# Databricks notebook source
tabelas_gold = [
    "workspace.gold.dim_municipio",
    "workspace.gold.dim_data",
    "workspace.gold.fato_rota_clima",
    "workspace.gold.agg_ranking_rotas",
    "workspace.gold.agg_clima_municipio",
    "workspace.gold.agg_clima_diario"
]

for tabela in tabelas_gold:
    print(f"Otimizando: {tabela}")

    spark.sql(f"""
        OPTIMIZE {tabela}
    """)

print("Otimização finalizada!")

# COMMAND ----------

