# Databricks notebook source
projeto = {
    "nome": "RotaDetetive",
    "objetivo": "Análise logística e meteorológica",
    "arquitetura": "Medallion Architecture",
    "plataforma": "Databricks Free",
    "linguagem": "Python e SQL",
    "apis": [
        "IBGE",
        "OSRM",
        "Open-Meteo"
    ],
    "camadas": [
        "Bronze",
        "Silver",
        "Gold"
    ],
    "orquestracao": "Databricks Workflows",
    "dashboard": "DASHBOARD_ROTADETETIVE"
}

for chave, valor in projeto.items():
    print(f"{chave}: {valor}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ROTADETETIVE
# MAGIC ## Documentação da Arquitetura de Dados
# MAGIC
# MAGIC ### 1. Visão geral
# MAGIC
# MAGIC O RotaDetetive é um projeto de Engenharia de Dados desenvolvido no Databricks, com o objetivo de integrar informações geográficas, logísticas e meteorológicas para gerar análises sobre rotas e condições climáticas.
# MAGIC
# MAGIC ### 2. Fontes de dados
# MAGIC
# MAGIC | API | Finalidade |
# MAGIC |---|---|
# MAGIC | IBGE | Informações geográficas e municípios |
# MAGIC | OSRM | Cálculo de rotas, distâncias e duração estimada |
# MAGIC | Open-Meteo | Informações meteorológicas históricas |
# MAGIC
# MAGIC ### 3. Arquitetura Medallion
# MAGIC
# MAGIC **Bronze — Dados brutos**
# MAGIC - Armazenamento dos dados originais.
# MAGIC - Preservação dos arquivos JSON.
# MAGIC - Metadados de ingestão e rastreabilidade.
# MAGIC
# MAGIC **Silver — Dados tratados**
# MAGIC - Normalização e tipagem.
# MAGIC - Explosão de estruturas aninhadas.
# MAGIC - Deduplicação.
# MAGIC - Padronização dos dados.
# MAGIC
# MAGIC **Gold — Dados analíticos**
# MAGIC - Dimensões de municípios e datas.
# MAGIC - Fato de rotas e clima.
# MAGIC - Agregações para análises.
# MAGIC - Indicadores para dashboards.
# MAGIC
# MAGIC ### 4. Orquestração
# MAGIC
# MAGIC O pipeline utiliza Databricks Workflows, organizando as tarefas de ingestão, processamento e validação em uma sequência controlada por dependências.
# MAGIC
# MAGIC ### 5. Qualidade dos dados
# MAGIC
# MAGIC Foram implementadas verificações de:
# MAGIC - Campos obrigatórios nulos.
# MAGIC - Registros duplicados.
# MAGIC - Valores inválidos.
# MAGIC - Integridade referencial.
# MAGIC - Indicadores de qualidade e auditoria.
# MAGIC
# MAGIC ### 6. Visualização
# MAGIC
# MAGIC O projeto possui um dashboard analítico com indicadores de distância, duração, velocidade estimada, ranking de rotas, precipitação e evolução da temperatura.
# MAGIC
# MAGIC ### 7. Tecnologias
# MAGIC
# MAGIC - Python
# MAGIC - SQL
# MAGIC - PySpark
# MAGIC - Delta Lake
# MAGIC - Unity Catalog
# MAGIC - Databricks Workflows
# MAGIC - APIs REST
# MAGIC - Databricks AI/BI Dashboards

# COMMAND ----------

