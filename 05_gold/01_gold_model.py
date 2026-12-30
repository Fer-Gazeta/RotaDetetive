# Databricks notebook source
# MAGIC %md
# MAGIC # Importação das bibliotecas e configuração

# COMMAND ----------

# Importa as funções nativas do PySpark para realizar transformações,
# cálculos, conversões e manipulações nos DataFrames.
from pyspark.sql import functions as F

# Importa Window para criar janelas analíticas,
# utilizadas posteriormente no cálculo dos rankings das rotas.
from pyspark.sql.window import Window

# Importa DeltaTable para trabalhar com tabelas no formato Delta Lake.
from delta.tables import DeltaTable


# Define o catálogo utilizado pelo projeto.
CATALOG = "workspace"

# Define o caminho lógico do schema Silver.
SILVER = "workspace.silver"

# Define o caminho lógico do schema Gold.
GOLD = "workspace.gold"


# Informa que a inicialização da camada Gold foi concluída.
print("Camada Gold inicializada!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Leitura das tabelas Silver

# COMMAND ----------

# Carrega a tabela de municípios tratados na camada Silver.
df_municipios = spark.table(
    f"{SILVER}.slv_municipios"
)

# Carrega a tabela de rotas tratadas na camada Silver.
df_rotas = spark.table(
    f"{SILVER}.slv_rotas"
)

# Carrega a tabela de observações climáticas por município e horário.
df_clima = spark.table(
    f"{SILVER}.slv_clima_horario"
)


# Conta e apresenta a quantidade de registros carregados
# em cada DataFrame para validar a leitura das tabelas.
print("Municípios:", df_municipios.count())
print("Rotas:", df_rotas.count())
print("Observações climáticas:", df_clima.count())

# COMMAND ----------

# MAGIC %md
# MAGIC # Construção da dimensão de municípios

# COMMAND ----------

# Cria a dimensão de municípios a partir dos dados tratados na Silver.
df_dim_municipio = (
    df_municipios

    # Seleciona os atributos geográficos e cadastrais
    # que serão disponibilizados para as análises.
    .select(
        F.col("municipio_id"),
        F.col("municipio_nome"),
        F.col("uf_sigla"),
        F.col("uf_nome"),
        F.col("regiao_nome"),
        F.col("mesorregiao_nome"),
        F.col("microrregiao_nome")
    )

    # Remove registros duplicados considerando o código do município.
    # Cada município deverá aparecer apenas uma vez na dimensão.
    .dropDuplicates(["municipio_id"])
)

# Exibe os registros da dimensão para conferência.
display(df_dim_municipio)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação da dimensão de municípios

# COMMAND ----------

# Grava a dimensão de municípios na camada Gold.
(
    df_dim_municipio.write

    # Define o formato de armazenamento Delta Lake.
    .format("delta")

    # Substitui os dados existentes na tabela a cada execução.
    .mode("overwrite")

    # Permite atualizar a estrutura da tabela caso o schema seja alterado.
    .option("overwriteSchema", "true")

    # Salva o DataFrame como uma tabela gerenciada no Unity Catalog.
    .saveAsTable("workspace.gold.dim_municipio")
)

# Confirma a criação da dimensão de municípios.
print("Dimensão de municípios criada!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Construção da dimensão calendário

# COMMAND ----------

# Cria a dimensão de datas utilizando as datas presentes
# nas observações meteorológicas da camada Silver.
df_dim_data = (
    df_clima

    # Extrai somente a data da coluna data_hora,
    # descartando a informação de horário.
    .select(
        F.to_date("data_hora").alias("data")
    )

    # Mantém somente datas distintas.
    .distinct()

    # Extrai o ano da data.
    .withColumn(
        "ano",
        F.year("data")
    )

    # Extrai o número do mês.
    .withColumn(
        "mes",
        F.month("data")
    )

    # Obtém o nome do mês.
    .withColumn(
        "nome_mes",
        F.date_format("data", "MMMM")
    )

    # Identifica o trimestre correspondente à data.
    .withColumn(
        "trimestre",
        F.quarter("data")
    )

    # Extrai o dia do mês.
    .withColumn(
        "dia",
        F.dayofmonth("data")
    )

    # Obtém o nome do dia da semana.
    .withColumn(
        "dia_semana",
        F.date_format("data", "EEEE")
    )

    # Retorna o número correspondente ao dia da semana.
    .withColumn(
        "dia_semana_numero",
        F.dayofweek("data")
    )

    # Cria uma chave numérica no formato AAAAMMDD.
    # Exemplo: 28/12/2026 será representado por 20261228.
    .withColumn(
        "data_id",
        F.date_format("data", "yyyyMMdd").cast("int")
    )
)

# Exibe a dimensão calendário para conferência.
display(df_dim_data)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação da dimensão calendário

# COMMAND ----------

# Grava a dimensão calendário na camada Gold.
(
    df_dim_data.write

    # Define o formato Delta Lake.
    .format("delta")

    # Substitui os registros existentes na tabela.
    .mode("overwrite")

    # Permite atualizar o schema da tabela.
    .option("overwriteSchema", "true")

    # Salva a dimensão calendário no Unity Catalog.
    .saveAsTable("workspace.gold.dim_data")
)

# Confirma a criação da dimensão calendário.
print("Dimensão calendário criada!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Preparação dos dados climáticos de origem e destino

# COMMAND ----------

# Cria um DataFrame com as informações meteorológicas
# dos municípios que poderão representar a origem das rotas.
clima_origem = df_clima.select(

    # Renomeia o código do município para identificar a origem.
    F.col("municipio_id").alias("origem_id"),

    # Mantém o horário da observação meteorológica.
    F.col("data_hora"),

    # Renomeia a temperatura para identificar a origem.
    F.col("temperatura_celsius").alias("temperatura_origem"),

    # Renomeia a precipitação para identificar a origem.
    F.col("precipitacao_mm").alias("precipitacao_origem"),

    # Renomeia a umidade para identificar a origem.
    F.col("umidade_percentual").alias("umidade_origem"),

    # Renomeia a velocidade do vento para identificar a origem.
    F.col("vento_kmh").alias("vento_origem")
)


# Cria outro DataFrame com as informações meteorológicas
# dos municípios que poderão representar o destino das rotas.
clima_destino = df_clima.select(

    # Renomeia o código do município para identificar o destino.
    F.col("municipio_id").alias("destino_id"),

    # Mantém o horário da observação meteorológica.
    F.col("data_hora"),

    # Renomeia a temperatura para identificar o destino.
    F.col("temperatura_celsius").alias("temperatura_destino"),

    # Renomeia a precipitação para identificar o destino.
    F.col("precipitacao_mm").alias("precipitacao_destino"),

    # Renomeia a umidade para identificar o destino.
    F.col("umidade_percentual").alias("umidade_destino"),

    # Renomeia a velocidade do vento para identificar o destino.
    F.col("vento_kmh").alias("vento_destino")
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Construção da tabela fato de rota e clima

# COMMAND ----------

# Inicia a construção da tabela fato relacionando
# as rotas com as condições meteorológicas de origem e destino.
df_fato_rota_clima = (
    df_rotas.alias("r")

    # Relaciona cada rota com os dados climáticos do município de origem.
    # A correspondência é realizada pelo código do município.
    .join(
        clima_origem.alias("co"),
        F.col("r.origem_id") == F.col("co.origem_id"),
        "inner"
    )

    # Relaciona os dados climáticos do município de destino.
    # Além do código do destino, exige que a observação climática
    # tenha o mesmo horário da observação utilizada na origem.
    .join(
        clima_destino.alias("cd"),
        (
            (F.col("r.destino_id") == F.col("cd.destino_id"))
            &
            (F.col("co.data_hora") == F.col("cd.data_hora"))
        ),
        "inner"
    )

    # Seleciona as informações que formarão a tabela fato.
    .select(
        # Identificadores dos municípios de origem e destino.
        F.col("r.origem_id"),
        F.col("r.destino_id"),

        # Data e horário das observações meteorológicas relacionadas.
        F.col("co.data_hora"),

        # Informações de distância e duração estimada da rota.
        F.col("r.distancia_km"),
        F.col("r.duracao_minutos"),

        # Condições meteorológicas no município de origem.
        F.col("co.temperatura_origem"),
        F.col("co.precipitacao_origem"),
        F.col("co.umidade_origem"),
        F.col("co.vento_origem"),

        # Condições meteorológicas no município de destino.
        F.col("cd.temperatura_destino"),
        F.col("cd.precipitacao_destino"),
        F.col("cd.umidade_destino"),
        F.col("cd.vento_destino")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Criação de indicadores calculados na tabela fato

# COMMAND ----------

# Complementa a tabela fato com indicadores calculados
# a partir das informações de rota e clima.
df_fato_rota_clima = (
    df_fato_rota_clima

    # Calcula a velocidade média estimada da rota em km/h.
    # A duração é convertida de minutos para horas.
    # O cálculo é realizado somente quando a duração é maior que zero.
    .withColumn(
        "velocidade_media_estimada_kmh",
        F.when(
            F.col("duracao_minutos") > 0,
            F.col("distancia_km") /
            (F.col("duracao_minutos") / 60)
        )
    )

    # Calcula a média de precipitação entre origem e destino.
    # Valores nulos são substituídos por zero antes do cálculo.
    .withColumn(
        "precipitacao_media_mm",
        (
            F.coalesce(F.col("precipitacao_origem"), F.lit(0.0))
            +
            F.coalesce(F.col("precipitacao_destino"), F.lit(0.0))
        ) / 2
    )

    # Calcula a diferença absoluta de temperatura
    # entre os municípios de origem e destino.
    .withColumn(
        "diferenca_temperatura",
        F.abs(
            F.col("temperatura_origem")
            -
            F.col("temperatura_destino")
        )
    )

    # Cria a chave da dimensão calendário no formato AAAAMMDD,
    # utilizando a data da observação meteorológica.
    .withColumn(
        "data_id",
        F.date_format(
            "data_hora",
            "yyyyMMdd"
        ).cast("int")
    )
)

# Exibe a tabela fato com os indicadores calculados.
display(df_fato_rota_clima)df_fato_rota_clima = (
    df_fato_rota_clima

    .withColumn(
        "velocidade_media_estimada_kmh",
        F.when(
            F.col("duracao_minutos") > 0,
            F.col("distancia_km") /
            (F.col("duracao_minutos") / 60)
        )
    )

    .withColumn(
        "precipitacao_media_mm",
        (
            F.coalesce(F.col("precipitacao_origem"), F.lit(0.0))
            +
            F.coalesce(F.col("precipitacao_destino"), F.lit(0.0))
        ) / 2
    )

    .withColumn(
        "diferenca_temperatura",
        F.abs(
            F.col("temperatura_origem")
            -
            F.col("temperatura_destino")
        )
    )

    .withColumn(
        "data_id",
        F.date_format(
            "data_hora",
            "yyyyMMdd"
        ).cast("int")
    )
)

display(df_fato_rota_clima)

# COMMAND ----------

# MAGIC %md
# MAGIC # Gravação da tabela fato

# COMMAND ----------

# Grava a tabela fato de rotas e condições climáticas na Gold.
(
    df_fato_rota_clima.write

    # Define o formato Delta Lake.
    .format("delta")

    # Substitui os dados existentes a cada execução.
    .mode("overwrite")

    # Permite atualizar a estrutura da tabela.
    .option("overwriteSchema", "true")

    # Salva a tabela fato no Unity Catalog.
    .saveAsTable("workspace.gold.fato_rota_clima")
)

# Confirma a gravação da tabela fato.
print("Tabela fato criada!")

# COMMAND ----------

# MAGIC %md
# MAGIC # Construção do ranking de rotas

# COMMAND ----------

# Cria uma tabela de indicadores para comparar as rotas
# de acordo com a distância e a duração estimada.
df_ranking_rotas = (
    df_rotas

    # Seleciona os identificadores, nomes dos municípios
    # e indicadores de distância e duração das rotas.
    .select(
        "origem_id",
        "origem_nome",
        "destino_id",
        "destino_nome",
        "distancia_km",
        "duracao_minutos"
    )

    # Cria um ranking de distância.
    # A ordenação decrescente coloca as maiores distâncias primeiro.
    # O dense_rank mantém a mesma posição para valores empatados,
    # sem pular a numeração da próxima posição.
    .withColumn(
        "ranking_distancia",
        F.dense_rank().over(
            Window.orderBy(
                F.col("distancia_km").desc()
            )
        )
    )

    # Cria um ranking de duração estimada.
    # As maiores durações recebem as primeiras posições.
    .withColumn(
        "ranking_duracao",
        F.dense_rank().over(
            Window.orderBy(
                F.col("duracao_minutos").desc()
            )
        )
    )
)


# Grava o ranking de rotas na camada Gold.
(
    df_ranking_rotas.write

    # Define o formato Delta Lake.
    .format("delta")

    # Substitui os dados existentes na tabela.
    .mode("overwrite")

    # Permite atualizar a estrutura da tabela.
    .option("overwriteSchema", "true")

    # Salva a tabela de ranking no Unity Catalog.
    .saveAsTable("workspace.gold.agg_ranking_rotas")
)

# Exibe o ranking calculado para conferência.
display(df_ranking_rotas)

# COMMAND ----------

# MAGIC %md
# MAGIC # Agregação climática por município

# COMMAND ----------

# Agrupa as observações meteorológicas por município e UF
# para gerar indicadores climáticos consolidados.
df_agg_clima = (
    df_clima

    # Define os campos que identificam cada agrupamento.
    .groupBy(
        "municipio_id",
        "municipio_nome",
        "uf"
    )

    # Calcula os indicadores meteorológicos de cada município.
    .agg(

        # Conta a quantidade total de observações meteorológicas.
        F.count("*").alias("total_observacoes"),

        # Calcula a temperatura média registrada.
        F.avg("temperatura_celsius")
            .alias("temperatura_media"),

        # Identifica a maior temperatura registrada.
        F.max("temperatura_celsius")
            .alias("temperatura_maxima"),

        # Calcula a precipitação média das observações.
        F.avg("precipitacao_mm")
            .alias("precipitacao_media"),

        # Soma os valores de precipitação do período consultado.
        F.sum("precipitacao_mm")
            .alias("precipitacao_acumulada"),

        # Identifica a maior velocidade do vento registrada.
        F.max("vento_kmh")
            .alias("vento_maximo"),

        # Calcula a umidade relativa média.
        F.avg("umidade_percentual")
            .alias("umidade_media")
    )
)


# Grava os indicadores climáticos consolidados por município.
(
    df_agg_clima.write

    # Define o formato Delta Lake.
    .format("delta")

    # Substitui os dados existentes na tabela.
    .mode("overwrite")

    # Permite atualizar o schema da tabela.
    .option("overwriteSchema", "true")

    # Salva a agregação climática no Unity Catalog.
    .saveAsTable("workspace.gold.agg_clima_municipio")
)

# Exibe os indicadores agrupados por município.
display(df_agg_clima)

# COMMAND ----------

# MAGIC %md
# MAGIC # Agregação climática diária

# COMMAND ----------

# Cria uma visão consolidada das condições meteorológicas
# por município e por dia.
df_agg_clima_diario = (
    df_clima

    # Agrupa os dados pelo código e nome do município
    # e pela data extraída da coluna data_hora.
    .groupBy(
        "municipio_id",
        "municipio_nome",
        F.to_date("data_hora").alias("data")
    )

    # Calcula os indicadores meteorológicos diários.
    .agg(

        # Calcula a temperatura média registrada no dia.
        F.avg("temperatura_celsius")
            .alias("temperatura_media"),

        # Identifica a maior temperatura registrada no dia.
        F.max("temperatura_celsius")
            .alias("temperatura_maxima"),

        # Soma a precipitação das observações do dia.
        F.sum("precipitacao_mm")
            .alias("precipitacao_total"),

        # Calcula a velocidade média do vento no dia.
        F.avg("vento_kmh")
            .alias("vento_medio"),

        # Identifica a maior velocidade do vento no dia.
        F.max("vento_kmh")
            .alias("vento_maximo")
    )
)


# Grava os indicadores climáticos diários na camada Gold.
(
    df_agg_clima_diario.write

    # Define o formato Delta Lake.
    .format("delta")

    # Substitui os dados existentes na tabela.
    .mode("overwrite")

    # Permite atualizar a estrutura da tabela.
    .option("overwriteSchema", "true")

    # Salva a agregação diária no Unity Catalog.
    .saveAsTable("workspace.gold.agg_clima_diario")
)

# Exibe os indicadores climáticos agrupados por dia.
display(df_agg_clima_diario)

# COMMAND ----------

# MAGIC %md
# MAGIC # Documentação das tabelas Gold

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Adiciona descrições às tabelas da camada Gold.
# MAGIC -- Esses comentários ajudam a documentar a finalidade de cada tabela
# MAGIC -- diretamente no catálogo do Databricks.
# MAGIC
# MAGIC -- Documenta a dimensão geográfica dos municípios.
# MAGIC COMMENT ON TABLE workspace.gold.dim_municipio
# MAGIC IS 'Dimensão geográfica com cadastro padronizado de municípios brasileiros.';
# MAGIC
# MAGIC -- Documenta a dimensão calendário.
# MAGIC COMMENT ON TABLE workspace.gold.dim_data
# MAGIC IS 'Dimensão calendário para análises temporais do RotaDetetive.';
# MAGIC
# MAGIC -- Documenta a tabela fato que relaciona rotas e clima.
# MAGIC COMMENT ON TABLE workspace.gold.fato_rota_clima
# MAGIC IS 'Fato analítica que relaciona rotas calculadas pelo OSRM com observações meteorológicas nos municípios de origem e destino.';
# MAGIC
# MAGIC -- Documenta a tabela de ranking das rotas.
# MAGIC COMMENT ON TABLE workspace.gold.agg_ranking_rotas
# MAGIC IS 'Ranking de rotas por distância e duração estimada.';
# MAGIC
# MAGIC -- Documenta os indicadores climáticos consolidados por município.
# MAGIC COMMENT ON TABLE workspace.gold.agg_clima_municipio
# MAGIC IS 'Indicadores meteorológicos agregados por município no período consultado.';
# MAGIC
# MAGIC -- Documenta os indicadores climáticos consolidados por dia.
# MAGIC COMMENT ON TABLE workspace.gold.agg_clima_diario
# MAGIC IS 'Indicadores meteorológicos agregados por município e dia.';

# COMMAND ----------

# MAGIC %md
# MAGIC # Documentação das colunas da tabela fato

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Adiciona descrições às principais colunas da tabela fato.
# MAGIC -- O objetivo é facilitar o entendimento dos campos por outros
# MAGIC -- profissionais que consultarem os dados no Unity Catalog.
# MAGIC
# MAGIC -- Documenta a distância estimada da rota em quilômetros.
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN distancia_km
# MAGIC COMMENT 'Distância estimada da rota em quilômetros.';
# MAGIC
# MAGIC -- Documenta a duração estimada da rota em minutos.
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN duracao_minutos
# MAGIC COMMENT 'Duração estimada da rota em minutos, retornada pelo OSRM.';
# MAGIC
# MAGIC -- Documenta a precipitação registrada no município de origem.
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN precipitacao_origem
# MAGIC COMMENT 'Precipitação horária no município de origem, em milímetros.';
# MAGIC
# MAGIC -- Documenta a precipitação registrada no município de destino.
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN precipitacao_destino
# MAGIC COMMENT 'Precipitação horária no município de destino, em milímetros.';
# MAGIC
# MAGIC -- Documenta a velocidade média estimada da rota.
# MAGIC ALTER TABLE workspace.gold.fato_rota_clima
# MAGIC ALTER COLUMN velocidade_media_estimada_kmh
# MAGIC COMMENT 'Velocidade média matemática estimada a partir da distância e duração da rota.';

# COMMAND ----------

# MAGIC %md
# MAGIC # Conferência das tabelas Gold

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Lista as tabelas existentes no schema Gold.
# MAGIC -- Permite verificar se as tabelas analíticas foram criadas.
# MAGIC SHOW TABLES IN workspace.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC # Validação da quantidade de registros

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Consulta a quantidade de registros de cada tabela Gold.
# MAGIC -- O UNION ALL reúne os resultados em uma única consulta,
# MAGIC -- permitindo comparar o volume de dados gerado por tabela.
# MAGIC
# MAGIC -- Conta os registros da dimensão de municípios.
# MAGIC SELECT
# MAGIC     'DIM_MUNICIPIO' AS tabela,
# MAGIC     COUNT(*) AS registros
# MAGIC FROM workspace.gold.dim_municipio
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da dimensão calendário.
# MAGIC SELECT
# MAGIC     'DIM_DATA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.dim_data
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da tabela fato de rotas e clima.
# MAGIC SELECT
# MAGIC     'FATO_ROTA_CLIMA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.fato_rota_clima
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da tabela de ranking de rotas.
# MAGIC SELECT
# MAGIC     'AGG_RANKING_ROTAS',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_ranking_rotas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da agregação climática por município.
# MAGIC SELECT
# MAGIC     'AGG_CLIMA_MUNICIPIO',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_clima_municipio
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Conta os registros da agregação climática diária.
# MAGIC SELECT
# MAGIC     'AGG_CLIMA_DIARIO',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_clima_diario;%sql
# MAGIC SELECT
# MAGIC     'DIM_MUNICIPIO' AS tabela,
# MAGIC     COUNT(*) AS registros
# MAGIC FROM workspace.gold.dim_municipio
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'DIM_DATA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.dim_data
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'FATO_ROTA_CLIMA',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.fato_rota_clima
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'AGG_RANKING_ROTAS',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_ranking_rotas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'AGG_CLIMA_MUNICIPIO',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_clima_municipio
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'AGG_CLIMA_DIARIO',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.gold.agg_clima_diario;

# COMMAND ----------

