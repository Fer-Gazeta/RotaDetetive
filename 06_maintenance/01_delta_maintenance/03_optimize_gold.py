# Databricks notebook source
# MAGIC %md
# MAGIC # Definição das tabelas Gold

# COMMAND ----------

# Cria uma lista com todas as tabelas que pertencem
# à camada Gold do projeto RotaDetetive.
#
# Essas tabelas armazenam dimensões, dados analíticos
# e indicadores consolidados utilizados nas consultas.
tabelas_gold = [
    "workspace.gold.dim_municipio",
    "workspace.gold.dim_data",
    "workspace.gold.fato_rota_clima",
    "workspace.gold.agg_ranking_rotas",
    "workspace.gold.agg_clima_municipio",
    "workspace.gold.agg_clima_diario"
]

# Percorre todas as tabelas definidas na lista tabelas_gold.
for tabela in tabelas_gold:

    # Informa no console qual tabela está sendo otimizada.
    # Isso permite acompanhar o progresso da execução.
    print(f"Otimizando: {tabela}")

    # Executa o comando OPTIMIZE na tabela Delta.
    # O Databricks reorganiza os arquivos de dados,
    # buscando melhorar a eficiência das consultas.
    spark.sql(f"""
        OPTIMIZE {tabela}
    """)

# Informa que o processamento de otimização foi finalizado.
print("Otimização finalizada!")

# COMMAND ----------

