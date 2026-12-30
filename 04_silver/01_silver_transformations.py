# Databricks notebook source
# MAGIC %md
# MAGIC # Importação das bibliotecas e configurações

# COMMAND ----------

# Importa as funções do PySpark utilizadas para seleção,
# transformação, limpeza e manipulação dos dados.
from pyspark.sql import functions as F

# Importa os tipos de dados do Spark SQL para utilização
# em operações de tipagem e estruturação dos DataFrames.
from pyspark.sql.types import *

# Importa o recurso DeltaTable para operações de MERGE
# e atualização das tabelas Delta.
from delta.tables import DeltaTable

# Importa recursos para manipulação de datas.
from datetime import datetime

# Define o catálogo utilizado pelo projeto.
CATALOG = "workspace"

# Define o schema de origem dos dados brutos.
BRONZE_SCHEMA = "bronze"

# Define o schema de destino dos dados tratados.
SILVER_SCHEMA = "silver"

# Define o caminho principal do Volume onde estão
# armazenados os arquivos originais das APIs.
BASE_VOLUME = "/Volumes/workspace/bronze/landing/"

# Confirma a inicialização das configurações da camada Silver.
print("Silver inicializada!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuração do modo de carga

# COMMAND ----------

# Cria um widget para selecionar o tipo de processamento
# que será utilizado durante a carga da camada Silver.

# Modo incremental: utiliza MERGE para inserir novos registros
# e atualizar registros existentes quando necessário.

# Modo full: realiza a substituição completa dos dados
# das tabelas de destino.

dbutils.widgets.dropdown(
    "modo_carga",
    "incremental",
    ["incremental", "full"],
    "Modo de carga"
)

# Recupera o modo de carga selecionado no widget.
modo_carga = dbutils.widgets.get("modo_carga")

# Exibe o modo selecionado para acompanhamento da execução.
print("Modo selecionado:", modo_carga)

# COMMAND ----------

# MAGIC %md
# MAGIC # Função para listar arquivos de metadados

# COMMAND ----------

# Cria uma função recursiva para localizar os arquivos
# de metadados gerados durante a ingestão das APIs.
#
# A função percorre os diretórios e subdiretórios,
# retornando somente arquivos com extensão .metadata.json.

def listar_metadados(path):

    # Inicializa a lista que armazenará os caminhos encontrados.
    arquivos = []

    # Lista os itens existentes no diretório informado.
    for item in dbutils.fs.ls(path):

        # Verifica se o item atual é um diretório.
        if item.isDir():

            # Caso seja um diretório, executa novamente
            # a função para pesquisar seus subdiretórios.
            arquivos.extend(
                listar_metadados(item.path)
            )

        # Verifica se o arquivo possui a extensão de metadados.
        elif item.path.endswith(".metadata.json"):

            # Adiciona o caminho do arquivo à lista de resultados.
            arquivos.append(item.path)

    # Retorna a lista de arquivos de metadados encontrados.
    return arquivos

# COMMAND ----------

# MAGIC %md
# MAGIC # Função para carregar metadados

# COMMAND ----------

# Define uma função responsável por localizar e carregar
# os arquivos de metadados de uma determinada entidade.
#
# Os metadados serão utilizados posteriormente para relacionar
# os registros da Bronze com suas informações de origem.

def carregar_metadados(entidade):

    # Monta o caminho do diretório correspondente à entidade.
    path = BASE_VOLUME + entidade + "/"

    # Localiza os arquivos de metadados no diretório,
    # incluindo seus subdiretórios.
    arquivos = listar_metadados(path)

    # Verifica se foram encontrados arquivos de metadados.
    if not arquivos:
        raise ValueError(
            f"Nenhum metadado encontrado: {entidade}"
        )

    # Lê os arquivos JSON de metadados utilizando Spark.
    # multiLine permite interpretar arquivos JSON multilinha.
    df = (
        spark.read
        .option("multiLine", "true")
        .json(arquivos)
    )

    # Retorna o DataFrame contendo os metadados carregados.
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC # Carregamento dos metadados OSRM e Open-Meteo

# COMMAND ----------

# Carrega os metadados das consultas realizadas na API OSRM,
# referentes às rotas entre os municípios.
metadata_osrm = carregar_metadados(
    "rotas_osrm"
)

# Carrega os metadados das consultas meteorológicas
# realizadas na API Open-Meteo.
metadata_clima = carregar_metadados(
    "clima_openmeteo"
)

# Apresenta os metadados das consultas de rotas.
display(metadata_osrm)

# Apresenta os metadados das consultas meteorológicas.
display(metadata_clima)

# COMMAND ----------

# MAGIC %md
# MAGIC # Organização dos metadados

# COMMAND ----------

# Cria um DataFrame específico para os metadados das rotas.
metadata_rotas = metadata_osrm.select(

    # Identificador único do lote de extração.
    # Será utilizado posteriormente para relacionar
    # os metadados com os registros da tabela Bronze.
    F.col("batch_id"),

    # Recupera o código IBGE do município de origem
    # e converte o valor para o tipo numérico long.
    F.col("metadata.origem_id").cast("long").alias("origem_id"),

    # Recupera o nome do município de origem.
    F.col("metadata.origem_nome").alias("origem_nome"),

    # Recupera o código IBGE do município de destino
    # e converte o valor para o tipo numérico long.
    F.col("metadata.destino_id").cast("long").alias("destino_id"),

    # Recupera o nome do município de destino.
    F.col("metadata.destino_nome").alias("destino_nome"),

    # Recupera a data e o horário da extração dos dados.
    F.col("extracted_at").alias("metadata_extracted_at")
)


# Cria um DataFrame específico para os metadados meteorológicos.
metadata_meteorologico = metadata_clima.select(

    # Identificador único do lote de extração.
    F.col("batch_id"),

    # Recupera o código IBGE do município consultado.
    F.col("metadata.municipio_id").cast("long").alias("municipio_id"),

    # Recupera o nome do município.
    F.col("metadata.municipio_nome").alias("municipio_nome"),

    # Recupera a sigla da unidade federativa.
    F.col("metadata.uf").alias("uf"),

    # Recupera a data inicial do período meteorológico consultado.
    F.col("metadata.data_inicio").alias("data_inicio"),

    # Recupera a data final do período meteorológico consultado.
    F.col("metadata.data_fim").alias("data_fim"),

    # Recupera a data e o horário da extração dos dados.
    F.col("extracted_at").alias("metadata_extracted_at")
)


# Exibe os metadados organizados das consultas de rotas.
display(metadata_rotas)

# Exibe os metadados organizados das consultas meteorológicas.
display(metadata_meteorologico)

# COMMAND ----------

# MAGIC %md
# MAGIC # Leitura e transformação dos municípios

# COMMAND ----------

# Carrega a tabela de municípios armazenada na camada Bronze.
# Essa tabela contém os dados originais retornados pela API do IBGE.
df_municipios_bronze = spark.table(
    "workspace.bronze.brz_municipios"
)


# Inicia a transformação dos dados cadastrais dos municípios.
df_municipios_silver = df_municipios_bronze.select(

    # Converte o identificador do município para o tipo long
    # e padroniza o nome da coluna como municipio_id.
    F.col("id").cast("long").alias("municipio_id"),

    # Remove espaços desnecessários no início e no final do nome
    # e padroniza as iniciais das palavras em maiúsculas.
    # Exemplo: "RIBEIRAO PRETO" pode ser normalizado
    # para "Ribeirao Preto", conforme o comportamento do initcap.
    F.initcap(
        F.trim(F.col("nome"))
    ).alias("municipio_nome"),

    # Recupera o código identificador da microrregião.
    F.col("microrregiao.id")
        .cast("long")
        .alias("microrregiao_id"),

    # Recupera e padroniza o nome da microrregião.
    F.initcap(
        F.trim(F.col("microrregiao.nome"))
    ).alias("microrregiao_nome"),

    # Recupera o código identificador da mesorregião.
    F.col("microrregiao.mesorregiao.id")
        .cast("long")
        .alias("mesorregiao_id"),

    # Recupera e padroniza o nome da mesorregião.
    F.initcap(
        F.trim(F.col("microrregiao.mesorregiao.nome"))
    ).alias("mesorregiao_nome"),

    # Recupera o código identificador da unidade federativa.
    F.col("microrregiao.mesorregiao.UF.id")
        .cast("long")
        .alias("uf_id"),

    # Recupera a sigla da unidade federativa.
    F.col("microrregiao.mesorregiao.UF.sigla")
        .alias("uf_sigla"),

    # Recupera e padroniza o nome da unidade federativa.
    F.initcap(
        F.trim(F.col("microrregiao.mesorregiao.UF.nome"))
    ).alias("uf_nome"),

    # Recupera o código identificador da região brasileira.
    F.col("microrregiao.mesorregiao.UF.regiao.id")
        .cast("long")
        .alias("regiao_id"),

    # Recupera e padroniza o nome da região brasileira.
    F.initcap(
        F.trim(F.col("microrregiao.mesorregiao.UF.regiao.nome"))
    ).alias("regiao_nome"),

    # Preserva informações técnicas de rastreabilidade
    # provenientes do processo de ingestão da camada Bronze.

    # Identifica o sistema de origem dos dados.
    F.col("_source_system"),

    # Registra o caminho do arquivo de origem.
    F.col("_source_file"),

    # Identifica o lote responsável pela extração.
    F.col("_batch_id"),

    # Preserva o hash utilizado para identificar o conteúdo original.
    F.col("_record_hash"),

    # Preserva a data e o horário da ingestão na Bronze.
    F.col("_ingestion_timestamp")
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Validação e deduplicação dos municípios

# COMMAND ----------

# Aplica regras básicas de qualidade aos dados dos municípios.
df_municipios_silver = (
    df_municipios_silver

    # Remove registros sem código identificador do município.
    .filter(F.col("municipio_id").isNotNull())

    # Remove registros sem nome do município.
    .filter(F.col("municipio_nome").isNotNull())

    # Remove registros sem sigla da unidade federativa.
    .filter(F.col("uf_sigla").isNotNull())

    # Remove duplicidades considerando o código do município.
    # Cada município será representado por um único registro.
    .dropDuplicates(["municipio_id"])
)


# Conta e apresenta a quantidade de municípios válidos.
print(
    "Municípios válidos:",
    df_municipios_silver.count()
)


# Exibe os municípios após as transformações e validações.
display(df_municipios_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC # Leitura e abertura dos dados de rotas

# COMMAND ----------

# Carrega os dados originais das rotas armazenados na camada Bronze.
df_rotas_bronze = spark.table(
    "workspace.bronze.brz_rotas"
)


# Inicia a transformação dos dados de rotas.
df_rotas_exploded = (
    df_rotas_bronze

    # A resposta da API OSRM possui um array chamado routes.
    # A função explode transforma cada elemento desse array
    # em uma linha individual do DataFrame.
    .withColumn(
        "route",
        F.explode("routes")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformação e enriquecimento das rotas

# COMMAND ----------

# Relaciona os dados das rotas com os metadados da extração
# e prepara os campos necessários para a camada Silver.
df_rotas_silver = (
    df_rotas_exploded.alias("r")

    # Relaciona cada resposta de rota com seus metadados.
    # O relacionamento utiliza o identificador do lote,
    # garantindo que os dados sejam associados à extração correta.
    .join(
        metadata_rotas.alias("m"),
        F.col("r._batch_id") == F.col("m.batch_id"),
        "inner"
    )

    # Seleciona e transforma os campos que formarão a tabela Silver.
    .select(

        # Identificador e nome do município de origem.
        F.col("m.origem_id"),
        F.col("m.origem_nome"),

        # Identificador e nome do município de destino.
        F.col("m.destino_id"),
        F.col("m.destino_nome"),

        # Recupera a distância original retornada pelo OSRM,
        # convertendo o valor para double.
        # A unidade original é metro.
        F.col("r.route.distance")
            .cast("double")
            .alias("distancia_metros"),

        # Converte a distância de metros para quilômetros.
        # A divisão por 1000 realiza a conversão de unidade.
        (
            F.col("r.route.distance") / 1000
        ).cast("double").alias("distancia_km"),

        # Recupera a duração original retornada pelo OSRM,
        # convertendo o valor para double.
        # A unidade original é segundo.
        F.col("r.route.duration")
            .cast("double")
            .alias("duracao_segundos"),

        # Converte a duração de segundos para minutos.
        # A divisão por 60 realiza a conversão de unidade.
        (
            F.col("r.route.duration") / 60
        ).cast("double").alias("duracao_minutos"),

        # Recupera o tipo de geometria retornado pela API.
        F.col("r.route.geometry.type")
            .alias("geometria_tipo"),

        # Converte o objeto de geometria para uma representação JSON.
        # Isso permite preservar as informações geométricas da rota
        # em uma coluna de texto.
        F.to_json(
            F.col("r.route.geometry")
        ).alias("geometria_json"),

        # Preserva informações técnicas de rastreabilidade da Bronze.

        # Sistema responsável pela origem dos dados.
        F.col("r._source_system"),

        # Caminho do arquivo original.
        F.col("r._source_file"),

        # Identificador do lote de extração.
        F.col("r._batch_id"),

        # Hash do conteúdo original.
        F.col("r._record_hash"),

        # Data e horário da ingestão na Bronze.
        F.col("r._ingestion_timestamp")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Validação e remoção de duplicidades das rotas

# COMMAND ----------

# Aplica regras de qualidade para manter somente
# as rotas que atendem aos critérios definidos.
df_rotas_silver = (
    df_rotas_silver

    # Remove registros sem identificador do município de origem.
    .filter(F.col("origem_id").isNotNull())

    # Remove registros sem identificador do município de destino.
    .filter(F.col("destino_id").isNotNull())

    # Elimina rotas em que origem e destino são o mesmo município.
    .filter(F.col("origem_id") != F.col("destino_id"))

    # Mantém somente rotas com distância positiva.
    .filter(F.col("distancia_km") > 0)

    # Mantém somente rotas com duração positiva.
    .filter(F.col("duracao_segundos") > 0)

    # Remove duplicidades considerando a combinação
    # entre município de origem e município de destino.
    .dropDuplicates([
        "origem_id",
        "destino_id"
    ])
)


# Conta e apresenta a quantidade de rotas válidas.
print("Rotas válidas:", df_rotas_silver.count())


# Exibe as rotas após as transformações e validações.
display(df_rotas_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC # Leitura e abertura dos dados meteorológicos

# COMMAND ----------

# Carrega os dados meteorológicos originais
# armazenados na tabela Bronze.
df_clima_bronze = spark.table(
    "workspace.bronze.brz_clima"
)


# Inicia o processo de transformação dos dados climáticos.
df_clima_zip = (
    df_clima_bronze

    # Cria uma coluna chamada weather contendo os registros
    # meteorológicos organizados em arrays.
    .withColumn(
        "weather",

        # A função arrays_zip combina os arrays de diferentes
        # variáveis meteorológicas pela posição de cada elemento.
        #
        # Assim, os valores correspondentes ao mesmo horário
        # ficam agrupados em uma única estrutura.
        F.explode(
            F.arrays_zip(

                # Array contendo os horários das observações.
                F.col("hourly.time"),

                # Array contendo as temperaturas horárias.
                F.col("hourly.temperature_2m"),

                # Array contendo os valores de precipitação.
                F.col("hourly.precipitation"),

                # Array contendo os valores de umidade relativa.
                F.col("hourly.relative_humidity_2m"),

                # Array contendo a velocidade do vento.
                F.col("hourly.wind_speed_10m"),

                # Array contendo os códigos das condições climáticas.
                F.col("hourly.weather_code")
            )
        )
    )
)


# Informa que os arrays meteorológicos foram desmembrados
# em registros individuais.
print("Arrays desaninados!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Enriquecimento e transformação dos dados climáticos

# COMMAND ----------

# Relaciona as observações meteorológicas da Bronze
# com os metadados de cada consulta realizada na API Open-Meteo.
df_clima_silver = (
    df_clima_zip.alias("c")

    # Relaciona os dados climáticos com seus respectivos metadados.
    # A associação é realizada pelo identificador do lote de extração.
    .join(
        metadata_meteorologico.alias("m"),
        F.col("c._batch_id") == F.col("m.batch_id"),
        "inner"
    )

    # Seleciona e transforma os campos que formarão a tabela Silver.
    .select(

        # Identificador do município consultado.
        F.col("m.municipio_id"),

        # Nome do município consultado.
        F.col("m.municipio_nome"),

        # Sigla da unidade federativa.
        F.col("m.uf"),

        # Converte o horário original da observação
        # para o tipo timestamp do Spark.
        # O formato informado corresponde ao padrão
        # de data e hora recebido da API.
        F.to_timestamp(
            F.col("c.weather.time"),
            "yyyy-MM-dd'T'HH:mm"
        ).alias("data_hora"),

        # Recupera a temperatura e converte o valor para double.
        # A unidade utilizada é grau Celsius.
        F.col("c.weather.temperature_2m")
            .cast("double")
            .alias("temperatura_celsius"),

        # Recupera a precipitação e converte o valor para double.
        # A unidade utilizada é milímetro.
        F.col("c.weather.precipitation")
            .cast("double")
            .alias("precipitacao_mm"),

        # Recupera a umidade relativa do ar.
        # Converte o valor para double e padroniza o nome da coluna.
        F.col("c.weather.relative_humidity_2m")
            .cast("double")
            .alias("umidade_percentual"),

        # Recupera a velocidade do vento e converte o valor para double.
        # A unidade utilizada é quilômetro por hora.
        F.col("c.weather.wind_speed_10m")
            .cast("double")
            .alias("vento_kmh"),

        # Recupera o código que representa a condição meteorológica
        # e converte o valor para inteiro.
        F.col("c.weather.weather_code")
            .cast("int")
            .alias("codigo_climatico"),

        # Preserva informações técnicas de rastreabilidade da Bronze.

        # Sistema responsável pela origem dos dados.
        F.col("c._source_system"),

        # Caminho do arquivo original.
        F.col("c._source_file"),

        # Identificador do lote de extração.
        F.col("c._batch_id"),

        # Hash do conteúdo original.
        F.col("c._record_hash"),

        # Data e horário da ingestão na Bronze.
        F.col("c._ingestion_timestamp")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Validação e deduplicação dos dados climáticos

# COMMAND ----------

# Aplica regras de qualidade aos registros meteorológicos.
df_clima_silver = (
    df_clima_silver

    # Remove registros sem identificador do município.
    .filter(F.col("municipio_id").isNotNull())

    # Remove registros sem data e horário da observação.
    .filter(F.col("data_hora").isNotNull())

    # Valida os valores de temperatura.
    # Aceita temperaturas nulas, mas quando existe valor,
    # exige que esteja entre -90 e 65 graus Celsius.
    .filter(
        F.col("temperatura_celsius").isNull()
        | F.col("temperatura_celsius").between(-90, 65)
    )

    # Valida os valores de precipitação.
    # Aceita valores nulos e valores iguais ou superiores a zero.
    .filter(
        F.col("precipitacao_mm").isNull()
        | (F.col("precipitacao_mm") >= 0)
    )

    # Valida a umidade relativa do ar.
    # Aceita valores nulos e valores entre 0% e 100%.
    .filter(
        F.col("umidade_percentual").isNull()
        | F.col("umidade_percentual").between(0, 100)
    )

    # Valida a velocidade do vento.
    # Aceita valores nulos e valores iguais ou superiores a zero.
    .filter(
        F.col("vento_kmh").isNull()
        | (F.col("vento_kmh") >= 0)
    )

    # Remove registros duplicados considerando a combinação
    # entre o município e o horário da observação meteorológica.
    .dropDuplicates([
        "municipio_id",
        "data_hora"
    ])
)


# Conta e apresenta a quantidade de observações meteorológicas válidas.
print(
    "Registros meteorológicos válidos:",
    df_clima_silver.count()
)


# Exibe os registros climáticos após as transformações e validações.
display(df_clima_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC # Função de gravação incremental (Upsert)

# COMMAND ----------

# Importa a classe Window para criar janelas analíticas
# utilizadas na identificação do registro mais recente por chave.
from pyspark.sql.window import Window


# Define uma função reutilizável para gravar dados
# nas tabelas da camada Silver.
#
# Parâmetros:
# df         = DataFrame que será gravado;
# table_name = nome da tabela de destino;
# keys       = lista de colunas utilizadas como chave de identificação.
def upsert_silver(
    df,
    table_name,
    keys
):

    # Monta o nome completo da tabela de destino,
    # utilizando o catálogo e o schema Silver definidos no início.
    full_table_name = (
        f"{CATALOG}.{SILVER_SCHEMA}.{table_name}"
    )


    # Define uma janela analítica para identificar
    # o registro mais recente de cada combinação de chaves.
    window_spec = (
        Window

        # Agrupa os registros de acordo com as chaves informadas.
        .partitionBy(*keys)

        # Ordena os registros do mais recente para o mais antigo.
        # Em caso de empate no horário de ingestão,
        # utiliza o identificador do lote como critério adicional.
        .orderBy(
            F.col("_ingestion_timestamp").desc(),
            F.col("_batch_id").desc()
        )
    )


    # Aplica a janela para numerar os registros de cada grupo.
    df = (
        df

        # Cria uma coluna temporária com a numeração dos registros.
        .withColumn(
            "_row_number",
            F.row_number().over(window_spec)
        )

        # Mantém somente o primeiro registro de cada grupo,
        # correspondente ao registro mais recente.
        .filter(F.col("_row_number") == 1)

        # Remove a coluna temporária utilizada na numeração.
        .drop("_row_number")
    )


    # Verifica se o modo selecionado é full
    # ou se a tabela de destino ainda não existe.
    if modo_carga == "full" or not spark.catalog.tableExists(
        full_table_name
    ):

        # Quando a carga é completa ou a tabela não existe,
        # grava o DataFrame substituindo os dados existentes.
        (
            df.write

            # Define o formato Delta Lake.
            .format("delta")

            # Substitui os dados existentes na tabela.
            .mode("overwrite")

            # Permite atualizar a estrutura da tabela.
            .option("overwriteSchema", "true")

            # Cria ou substitui a tabela no Unity Catalog.
            .saveAsTable(full_table_name)
        )

        # Informa que a tabela foi criada ou recriada.
        print("Tabela criada/recriada:", full_table_name)

    else:

        # Recupera a tabela Delta existente
        # para realizar a operação de atualização e inserção.
        delta_table = DeltaTable.forName(
            spark,
            full_table_name
        )


        # Monta dinamicamente a condição de relacionamento
        # entre os registros existentes e os novos registros.
        #
        # Para cada chave informada, cria uma condição de igualdade.
        # Quando existem várias chaves, utiliza AND entre elas.
        condition = " AND ".join(
            [
                f"target.{key} = source.{key}"
                for key in keys
            ]
        )


        # Executa a operação MERGE na tabela Delta.
        (
            delta_table.alias("target")

            # Relaciona os registros existentes na tabela
            # com os registros recebidos no DataFrame.
            .merge(
                df.alias("source"),
                condition
            )

            # Atualiza registros que já existem na tabela,
            # somente quando o hash do conteúdo for diferente.
            #
            # O operador <=> realiza uma comparação null-safe:
            # também considera corretamente os casos em que
            # um dos valores ou ambos são nulos.
            .whenMatchedUpdateAll(
                condition="""
                NOT (
                    target._record_hash
                    <=> source._record_hash
                )
                """
            )

            # Insere os registros que ainda não possuem
            # correspondência na tabela de destino.
            .whenNotMatchedInsertAll()

            # Executa efetivamente a operação MERGE.
            .execute()
        )

        # Informa que a operação de Upsert foi concluída.
        print("Upsert concluído:", full_table_name)


    # Conta e apresenta a quantidade de registros considerados
    # no DataFrame após a seleção do registro mais recente por chave.
    print(
        "Registros considerados:",
        df.count()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação da dimensão de municípios Silver

# COMMAND ----------

# Executa a função de Upsert para gravar os municípios tratados.
upsert_silver(

    # DataFrame contendo os municípios validados e padronizados.
    df=df_municipios_silver,

    # Nome da tabela de destino na camada Silver.
    table_name="slv_municipios",

    # Define o código do município como chave de identificação.
    # Cada município será identificado pelo seu municipio_id.
    keys=["municipio_id"]
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação das rotas Silver

# COMMAND ----------

# Executa a função de Upsert para gravar as rotas tratadas.
upsert_silver(

    # DataFrame contendo as rotas validadas e transformadas.
    df=df_rotas_silver,

    # Nome da tabela de destino na camada Silver.
    table_name="slv_rotas",

    # Define a combinação entre origem e destino como chave.
    # Uma rota será identificada pela combinação dos dois municípios.
    keys=[
        "origem_id",
        "destino_id"
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação dos dados meteorológicos Silver

# COMMAND ----------

# Executa a função de Upsert para gravar as observações climáticas.
upsert_silver(

    # DataFrame contendo os dados meteorológicos tratados.
    df=df_clima_silver,

    # Nome da tabela de destino na camada Silver.
    table_name="slv_clima_horario",

    # Define município e data/hora como chave de identificação.
    # Cada observação será identificada pelo município
    # e pelo horário em que foi registrada.
    keys=[
        "municipio_id",
        "data_hora"
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Conferência das tabelas Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Lista as tabelas existentes no schema Silver.
# MAGIC -- Permite verificar se as três tabelas foram criadas
# MAGIC -- ou estão disponíveis após o processamento.
# MAGIC SHOW TABLES IN workspace.silver;