# Databricks notebook source
# MAGIC %md
# MAGIC ## Lista os catálogos disponíveis
# MAGIC
# MAGIC

# COMMAND ----------

# Lista os catálogos disponíveis no Unity Catalog,
# permitindo verificar a existência do catálogo workspace
# que será utilizado na estrutura do projeto RotaDetetive.

%sql
SHOW CATALOGS;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Consultar os schemas existentes

# COMMAND ----------

# Consulta os schemas existentes no catálogo workspace,
# permitindo verificar a organização atual das camadas
# de armazenamento do projeto.

%sql
SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %md
# MAGIC # Criar as camadas da arquitetura Medallion

# COMMAND ----------

# Cria os três schemas que compõem a arquitetura Medallion
# do projeto RotaDetetive dentro do catálogo workspace.

# Bronze: armazenamento dos dados brutos provenientes das APIs.
# Silver: dados tratados, transformados e normalizados.
# Gold: dados modelados e preparados para análises e indicadores.

# IF NOT EXISTS evita erros caso os schemas já existam.
# COMMENT registra a finalidade de cada camada no Unity Catalog.


%sql
CREATE SCHEMA IF NOT EXISTS workspace.bronze
COMMENT 'Camada de dados brutos do Projeto RotaDetetive';

CREATE SCHEMA IF NOT EXISTS workspace.silver
COMMENT 'Camada de dados tratados, tranformados e normalizados';

CREATE SCHEMA IF NOT EXISTS workspace.gold
COMMENT 'Camada de dados analíticos e indicadores';

# COMMAND ----------

# MAGIC %md
# MAGIC # Criar o Volume de armazenamento

# COMMAND ----------

# Cria o Volume landing dentro do schema Bronze.
# Esse Volume será utilizado para armazenar os arquivos
# brutos recebidos das integrações com as APIs REST.

# O armazenamento dos arquivos de origem permite
# preservar os dados antes das etapas de transformação.

# IF NOT EXISTS evita recriar o Volume caso ele já exista.

%sql
CREATE VOLUME IF NOT EXISTS
workspace.bronze.landing
COMMENT 'Volume para dados brutos do Projeto RotaDetetive';

# COMMAND ----------

# MAGIC %md
# MAGIC # Validar o acesso ao Volume

# COMMAND ----------

# Define o caminho de acesso ao Volume landing
# criado no Unity Catalog, dentro da camada Bronze.
volume_path =  "/Volumes/workspace/bronze/landing/"

# Lista os arquivos e diretórios existentes no Volume,
# validando se o caminho está acessível pelo Databricks.
files = dbutils.fs.ls(volume_path)

# Exibe informações para confirmar a acessibilidade
# do Volume e apresentar a quantidade de itens encontrados.
print("Volume acessível!")
print(f"Caminho: {volume_path}")
print(f"Arquivos encontrados: {len(files)}")

# COMMAND ----------

