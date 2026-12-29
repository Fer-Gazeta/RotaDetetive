# Databricks notebook source
# MAGIC %md
# MAGIC # RotaDetetive — Projeto de Engenharia de Dados
# MAGIC
# MAGIC ## Visão executiva
# MAGIC
# MAGIC O RotaDetetive é uma solução de Engenharia de Dados desenvolvida para integrar informações geográficas, logísticas e meteorológicas, permitindo analisar rotas e comparar condições climáticas entre diferentes municípios.
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Construir um pipeline de dados automatizado, capaz de consumir diferentes APIs REST, processar estruturas JSON e disponibilizar informações consolidadas para análises.
# MAGIC
# MAGIC ## Fontes de dados
# MAGIC
# MAGIC - IBGE: informações geográficas e municipais.
# MAGIC - OSRM: distâncias e durações estimadas de rotas.
# MAGIC - Open-Meteo: dados meteorológicos históricos.
# MAGIC
# MAGIC ## Arquitetura
# MAGIC
# MAGIC Implementação da arquitetura Medallion:
# MAGIC
# MAGIC - Bronze: ingestão e armazenamento dos dados originais.
# MAGIC - Silver: limpeza, normalização e transformação.
# MAGIC - Gold: modelagem analítica e agregações.
# MAGIC
# MAGIC ## Tecnologias utilizadas
# MAGIC
# MAGIC Python, SQL, PySpark, Delta Lake, Unity Catalog, Databricks Workflows e APIs REST.
# MAGIC
# MAGIC ## Governança e qualidade
# MAGIC
# MAGIC Implementação de histórico Delta, Time Travel, otimização, verificações de qualidade, auditoria, inventário de esquemas e documentação da linhagem.
# MAGIC
# MAGIC ## Automação
# MAGIC
# MAGIC Orquestração das etapas de ingestão, processamento e validação por meio do Databricks Workflows, com execução agendada.
# MAGIC
# MAGIC ## Resultado
# MAGIC
# MAGIC Disponibilização de um dashboard analítico para acompanhamento de distâncias, durações estimadas, ranking de rotas, precipitação e temperatura.
# MAGIC
# MAGIC ## Evolução futura
# MAGIC
# MAGIC - Incrementar o processamento para suportar novas extrações sem reconstruir desnecessariamente os dados.
# MAGIC - Expandir as fontes logísticas e meteorológicas.
# MAGIC - Melhorar o monitoramento e alertas.
# MAGIC - Desenvolver análises mais avançadas de impacto climático na logística.

# COMMAND ----------

