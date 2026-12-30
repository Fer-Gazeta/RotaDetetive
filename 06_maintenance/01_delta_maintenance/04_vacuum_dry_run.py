# Databricks notebook source
# MAGIC %md
# MAGIC # Simulação de limpeza de arquivos Delta

# COMMAND ----------

# Executa uma simulação do comando VACUUM na tabela fato_rota_clima.
#
# O VACUUM é utilizado para identificar e remover arquivos antigos
# que não são mais necessários para a tabela Delta,
# respeitando as regras de retenção configuradas.
#
# A opção DRY RUN executa somente uma simulação:
# identifica os arquivos elegíveis para remoção,
# mas não exclui nenhum arquivo.
#
# O método show(truncate=False) apresenta o resultado completo,
# sem truncar os caminhos dos arquivos retornados.
spark.sql("""
    VACUUM workspace.gold.fato_rota_clima DRY RUN
""").show(truncate=False)

# COMMAND ----------

