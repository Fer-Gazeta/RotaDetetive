# Databricks notebook source
# MAGIC %md
# MAGIC # Importação das bibliotecas

# COMMAND ----------


# Importa as funções do PySpark utilizadas para transformação,
# criação de colunas, manipulação de dados e cálculos.
from pyspark.sql import functions as F

# Importa o recurso DeltaTable para executar operações
# de MERGE nas tabelas da camada Bronze.
from delta.tables import DeltaTable

# Importa recursos para manipulação de datas.
from datetime import datetime

# Exibe mensagens de confirmação do carregamento das bibliotecas
# e apresenta a versão do Spark utilizada na sessão.
print("Bibliotecas carregadas!")
print("Spark:", spark.version)

# COMMAND ----------

# MAGIC %md
# MAGIC # Configurações do ambiente

# COMMAND ----------

# Define o catálogo utilizado para armazenar as tabelas do projeto.
CATALOG = "workspace"

# Define o schema correspondente à camada Bronze.
SCHEMA = "bronze"

# Define o diretório principal onde estão armazenados
# os arquivos JSON brutos provenientes das APIs.
BASE_VOLUME = (
    "/Volumes/workspace/bronze/landing/"
)

# Cria um dicionário de configuração para relacionar
# cada entidade de origem com sua tabela Delta de destino
# e respectivo sistema de origem.
TABLES = {
    "municipios_ibge": {
        "table": "brz_municipios",
        "source": "IBGE"
    },

    "rotas_osrm": {
        "table": "brz_rotas",
        "source": "OSRM"
    },

    "clima_openmeteo": {
        "table": "brz_clima",
        "source": "OPEN_METEO"
    }
}

# Confirma o carregamento das configurações.
print("Configurações carregadas!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Função para listar arquivos JSON

# COMMAND ----------

# Cria uma função recursiva para localizar os arquivos JSON
# armazenados no Volume de landing da camada Bronze.

# A função percorre os diretórios e subdiretórios,
# retornando somente os arquivos JSON de dados,
# desconsiderando os arquivos terminados em .metadata.json.

def listar_json(path):

    # Inicializa uma lista para armazenar os caminhos
    # dos arquivos JSON encontrados.
    arquivos = []

    # Lista os conteúdos existentes no diretório informado.
    conteudo = dbutils.fs.ls(path)

    # Percorre todos os itens encontrados no diretório.
    for item in conteudo:

        # Verifica se o item encontrado é um diretório.
        if item.isDir():

            # Se for um diretório, executa novamente a função
            # para pesquisar os arquivos em seu interior.
            arquivos.extend(
                listar_json(item.path)
            )

        # Verifica se o arquivo possui extensão JSON
        # e se não corresponde a um arquivo de metadados.
        elif (
            item.path.endswith(".json")
            and not item.path.endswith(".metadata.json")
        ):

            # Adiciona o caminho do arquivo à lista de resultados.
            arquivos.append(item.path)

    # Retorna todos os arquivos JSON encontrados.
    return arquivos

# COMMAND ----------

# MAGIC %md
# MAGIC # Inspeção dos arquivos disponíveis

# COMMAND ----------

# Percorre todas as entidades configuradas no dicionário TABLES
# para identificar os arquivos disponíveis no Volume Bronze.

for entidade in TABLES:

    # Monta o caminho correspondente à entidade atual.
    path = BASE_VOLUME + entidade + "/"

    # Localiza os arquivos JSON disponíveis no diretório.
    arquivos = listar_json(path)

    # Apresenta a identificação da entidade e a quantidade
    # de arquivos encontrados.
    print("\nEntidade:", entidade)
    print("Arquivos encontrados:", len(arquivos))

    # Exibe individualmente os caminhos dos arquivos encontrados.
    for arquivo in arquivos:
        print(arquivo)

# COMMAND ----------

# MAGIC %md
# MAGIC # Preparação dos dados para a Bronze

# COMMAND ----------

# Define uma função responsável por ler os arquivos JSON
# e preparar os dados para gravação nas tabelas Delta.
#
# São adicionadas colunas técnicas para identificar a origem,
# o momento da ingestão, o lote e a data de extração.
#
# Também é criado um hash para identificar o conteúdo
# dos registros e apoiar o controle de reprocessamentos.

def preparar_bronze(
    arquivos,
    source_system
):

    # Verifica se existem arquivos disponíveis para processamento.
    if not arquivos:
        raise ValueError(
            f"Nenhum arquivo encontrado para {source_system}"
        )

    # Lê os arquivos JSON originais utilizando o Spark.
    # multiLine permite interpretar documentos JSON multilinha.
    # PERMISSIVE permite tratar registros com problemas
    # sem interromper imediatamente toda a leitura.
    df = (
        spark.read
        .option("multiLine", "true")
        .option("mode", "PERMISSIVE")
        .json(arquivos)
    )

    # Identifica e armazena os nomes das colunas originais
    # antes da inclusão dos metadados técnicos.
    colunas_originais = df.columns

    # Adiciona informações técnicas de rastreabilidade
    # ao DataFrame de origem.
    df = (
        df
        # Registra a data e hora em que o dado foi ingerido.
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )

        # Registra o caminho do arquivo JSON de origem.
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )

        # Identifica o sistema responsável pelo fornecimento dos dados.
        .withColumn(
            "_source_system",
            F.lit(source_system)
        )

        # Extrai o identificador do lote a partir do nome do arquivo.
        .withColumn(
            "_batch_id",
            F.regexp_extract(
                F.col("_source_file"),
                r"([^/]+)\.json$",
                1
            )
        )

        # Extrai o ano da data de extração presente no caminho.
        .withColumn(
            "_extraction_year",
            F.regexp_extract(
                F.col("_source_file"),
                r"year=(\d+)",
                1
            ).cast("int")
        )

        # Extrai o mês da data de extração presente no caminho.
        .withColumn(
            "_extraction_month",
            F.regexp_extract(
                F.col("_source_file"),
                r"month=(\d+)",
                1
            ).cast("int")
        )

        # Extrai o dia da data de extração presente no caminho.
        .withColumn(
            "_extraction_day",
            F.regexp_extract(
                F.col("_source_file"),
                r"day=(\d+)",
                1
            ).cast("int")
        )
    )

    # Constrói uma coluna de data utilizando os componentes
    # de ano, mês e dia extraídos do caminho do arquivo.
    df = df.withColumn(
        "_extraction_date",
        F.to_date(
            F.concat_ws(
                "-",
                F.col("_extraction_year"),
                F.lpad(
                    F.col("_extraction_month").cast("string"),
                    2,
                    "0"
                ),
                F.lpad(
                    F.col("_extraction_day").cast("string"),
                    2,
                    "0"
                )
            )
        )
    )

    # Cria um hash SHA-256 com base no conteúdo das colunas
    # originais do registro.
    # Essa identificação técnica auxilia no reconhecimento
    # de registros com o mesmo conteúdo em reprocessamentos.
    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(c)
                        for c in colunas_originais
                    ]
                )
            ),
            256
        )
    )

    # Retorna o DataFrame preparado para gravação na Bronze.
    return dfdef preparar_bronze(
    arquivos,
    source_system
):

    if not arquivos:
        raise ValueError(
            f"Nenhum arquivo encontrado para {source_system}"
        )

    # Leitura dos JSONs originais
    df = (
        spark.read
        .option("multiLine", "true")
        .option("mode", "PERMISSIVE")
        .json(arquivos)
    )

    # Identificar as colunas originais
    colunas_originais = df.columns

    # Metadados técnicos
    df = (
        df
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )
        .withColumn(
            "_source_system",
            F.lit(source_system)
        )
        .withColumn(
            "_batch_id",
            F.regexp_extract(
                F.col("_source_file"),
                r"([^/]+)\.json$",
                1
            )
        )
        .withColumn(
            "_extraction_year",
            F.regexp_extract(
                F.col("_source_file"),
                r"year=(\d+)",
                1
            ).cast("int")
        )
        .withColumn(
            "_extraction_month",
            F.regexp_extract(
                F.col("_source_file"),
                r"month=(\d+)",
                1
            ).cast("int")
        )
        .withColumn(
            "_extraction_day",
            F.regexp_extract(
                F.col("_source_file"),
                r"day=(\d+)",
                1
            ).cast("int")
        )
    )

    # Data de extração
    df = df.withColumn(
        "_extraction_date",
        F.to_date(
            F.concat_ws(
                "-",
                F.col("_extraction_year"),
                F.lpad(
                    F.col("_extraction_month").cast("string"),
                    2,
                    "0"
                ),
                F.lpad(
                    F.col("_extraction_day").cast("string"),
                    2,
                    "0"
                )
            )
        )
    )

    # Hash técnico para identificar reprocessamentos
    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(c)
                        for c in colunas_originais
                    ]
                )
            ),
            256
        )
    )

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação na tabela Delta Bronze

# COMMAND ----------

# Define uma função responsável por gravar os dados preparados
# nas respectivas tabelas Delta da camada Bronze.
#
# Na primeira execução, cria a tabela.
# Nas execuções seguintes, utiliza MERGE para inserir
# somente registros que ainda não estejam registrados,
# considerando o arquivo de origem e o hash do conteúdo.

def gravar_delta_bronze(
    df,
    table_name
):

    # Monta o nome completo da tabela utilizando
    # o catálogo, schema e nome da tabela de destino.
    full_table_name = (
        f"{CATALOG}.{SCHEMA}.{table_name}"
    )

    # Verifica se a tabela Delta já existe no catálogo.
    if not spark.catalog.tableExists(full_table_name):

        # Caso não exista, grava o DataFrame como uma nova
        # tabela no formato Delta, utilizando overwrite
        # para definir o conteúdo inicial da tabela.
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(full_table_name)
        )

        # Informa a criação da tabela.
        print(
            "Tabela criada:",
            full_table_name
        )

    else:

        # Caso a tabela já exista, recupera sua referência
        # como uma tabela Delta para realizar a operação MERGE.
        delta_table = DeltaTable.forName(
            spark,
            full_table_name
        )

        # Executa a mesclagem entre os registros existentes
        # na tabela de destino e os novos registros recebidos.
        (
            delta_table.alias("target")
            .merge(
                df.alias("source"),

                # Compara o arquivo de origem e o hash do registro.
                # Registros com essa combinação já existente
                # não serão inseridos novamente.
                """
                target._source_file = source._source_file
                AND target._record_hash = source._record_hash
                """
            )

            # Insere todos os campos dos registros que ainda
            # não possuem correspondência na tabela de destino.
            .whenNotMatchedInsertAll()

            # Executa a operação MERGE.
            .execute()
        )

# COMMAND ----------

# MAGIC %md
# MAGIC # Execução do processamento Bronze

# COMMAND ----------

# Inicializa uma lista para armazenar o resumo dos resultados
# de processamento de cada entidade.

resultados_bronze = []

# Percorre todas as entidades e suas configurações
# definidas anteriormente no dicionário TABLES.
for entidade, config in TABLES.items():

    # Apresenta a identificação da entidade em processamento.
    print("\n================================")
    print("PROCESSANDO:", entidade)
    print("================================")

    # Monta o caminho do diretório da entidade no Volume.
    path = BASE_VOLUME + entidade + "/"

    # Localiza todos os arquivos JSON disponíveis.
    arquivos = listar_json(path)

    # Informa a quantidade de arquivos encontrados.
    print("Arquivos encontrados:", len(arquivos))

    # Verifica se existem arquivos para processamento.
    # Caso não existam, apresenta uma mensagem e passa
    # para a próxima entidade.
    if not arquivos:
        print("Nenhum arquivo para processar.")
        continue

    # Lê os arquivos e prepara os dados com os metadados
    # técnicos, identificando o respectivo sistema de origem.
    df_bronze = preparar_bronze(
        arquivos=arquivos,
        source_system=config["source"]
    )

    # Apresenta a estrutura de colunas e tipos de dados
    # do DataFrame preparado.
    print("Schema recebido:")
    df_bronze.printSchema()

    # Calcula a quantidade de registros preparados.
    total_registros = df_bronze.count()

    # Grava os dados na tabela Delta correspondente
    # à entidade atualmente processada.
    gravar_delta_bronze(
        df=df_bronze,
        table_name=config["table"]
    )

    # Registra no resumo a entidade, a tabela de destino
    # e a quantidade de registros lidos.
    resultados_bronze.append({
        "entidade": entidade,
        "tabela": config["table"],
        "registros_lidos": total_registros
    })

    # Exibe a quantidade de registros processados.
    print("Registros processados:", total_registros)

# Informa a conclusão do processamento das entidades.
print("\n===== BRONZE FINALIZADA =====")

# COMMAND ----------

# MAGIC %md
# MAGIC # Listagem das tabelas Bronze

# COMMAND ----------

# Consulta as tabelas existentes no schema Bronze
# do catálogo workspace.
# Permite verificar a disponibilidade das tabelas
# após a execução do processo de carga.

%sql
SHOW TABLES IN workspace.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC # Contagem de registros por entidade

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Consulta a quantidade de registros armazenados
# MAGIC -- em cada tabela da camada Bronze.
# MAGIC -- UNION ALL combina os resultados das três consultas
# MAGIC --# em uma única estrutura de apresentação.
# MAGIC
# MAGIC -- Conta os registros da tabela de municípios.
# MAGIC SELECT
# MAGIC     'MUNICIPIOS' AS entidade,
# MAGIC     COUNT(*) AS quantidade
# MAGIC FROM workspace.bronze.brz_municipios
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da tabela de rotas.
# MAGIC SELECT
# MAGIC     'ROTAS',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.bronze.brz_rotas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da tabela de clima.
# MAGIC SELECT
# MAGIC     'CLIMA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.bronze.brz_clima;

# COMMAND ----------

# MAGIC %md
# MAGIC # Amostra dos municípios

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Recupera até cinco registros da tabela Bronze de municípios
# MAGIC -- para inspeção dos dados carregados.
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.brz_municipios
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta dos dados de rotas

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Recupera os registros armazenados na tabela Bronze de rotas.
# MAGIC -- Permite inspecionar os dados originais recebidos da API OSRM
# MAGIC -- e os metadados técnicos adicionados durante a ingestão.
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.brz_rotas;

# COMMAND ----------

# MAGIC %md
# MAGIC # Amostra dos dados meteorológicos

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Recupera até dois registros da tabela Bronze de clima
# MAGIC -- para inspeção da estrutura dos dados meteorológicos.
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.brz_clima
# MAGIC LIMIT 2;

# COMMAND ----------

# MAGIC %md
# MAGIC # Detalhes da tabela Delta

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Apresenta informações técnicas sobre a tabela Bronze de clima,
# MAGIC -- incluindo formato de armazenamento, localização e propriedades
# MAGIC -- relacionadas à estrutura da tabela Delta.
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC workspace.bronze.brz_clima;

# COMMAND ----------

# MAGIC %md
# MAGIC # Histórico de operações Delta

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Consulta o histórico de operações realizadas na tabela
# MAGIC -- Bronze de clima.
# MAGIC
# MAGIC -- Permite acompanhar operações de gravação, MERGE e outras
# MAGIC -- alterações registradas pelo Delta Lake, além de informações
# MAGIC -- sobre as respectivas versões da tabela.
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC workspace.bronze.brz_clima;

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Relatório de Carga Bronze — RotaDetetive
# MAGIC %md
# MAGIC # Carga Bronze do RotaDetetive — Execução de 28/12/2026
# MAGIC
# MAGIC A camada bronze do projeto RotaDetetive foi carregada com sucesso em 28/12/2026: 10 arquivos JSON de 3 fontes externas (IBGE, OSRM e Open-Meteo) foram processados e gravados em 3 tabelas Delta no catálogo `workspace`, schema `bronze` — `brz_municipios` (645 registros), `brz_rotas` (5) e `brz_clima` (4). Todos os registros carregam metadados técnicos completos (timestamp de ingestão, arquivo de origem, sistema-fonte, batch, data de extração e hash do registro), e a gravação usa MERGE idempotente pela combinação `_source_file` + `_record_hash`, permitindo reprocessamentos sem duplicar dados.
# MAGIC
# MAGIC ## Volume ingerido
# MAGIC
# MAGIC O lote único de 28/12/2026 concentrou 10 arquivos no landing volume: 1 arquivo de municípios do IBGE, 5 respostas de rota do OSRM e 4 consultas de clima do Open-Meteo, todos em `year=2026/month=12/day=28`. A distribuição de registros por tabela ficou: MUNICIPIOS 645, ROTAS 5, CLIMA 4.
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/4cb8ed00-1769-400e-9cb6-6ff52737f842/visualization/14d67125-fd95-4ffa-a614-b68a2b5ad0f3
# MAGIC :::
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/4cb8ed00-1769-400e-9cb6-6ff52737f842/result/0
# MAGIC :::
# MAGIC
# MAGIC A assimetria de volumes é esperada: municípios chegam como uma listagem completa, enquanto cada registro de rota e de clima corresponde a uma resposta individual da API de origem.
# MAGIC
# MAGIC ## Municípios (IBGE)
# MAGIC
# MAGIC A tabela `brz_municipios` contém os 645 municípios do estado de São Paulo, com 645 IDs IBGE distintos — cobertura integral do estado, sem duplicatas. O schema preserva a hierarquia territorial do IBGE em structs aninhados (município → microrregião → mesorregião → UF → região, além das regiões imediata e intermediária).