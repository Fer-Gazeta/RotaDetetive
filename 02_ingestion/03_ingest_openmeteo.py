# Databricks notebook source
# MAGIC %md
# MAGIC # Importando biblioteca compartilhada

# COMMAND ----------

# Executa o notebook de biblioteca compartilhada para reutilizar
# as funções de consulta às APIs e armazenamento dos dados brutos.

# Disponibiliza as funções get_api_data() e save_raw_json()
# para utilização durante o processo de ingestão meteorológica.

%run ../01_libraries/00_api_client

# COMMAND ----------

# MAGIC %md
# MAGIC # Criando/Configurando parâmetros

# COMMAND ----------

# Importa recursos para manipulação de datas e horários.
# timedelta permite calcular intervalos entre datas.
# timezone permite trabalhar com o padrão UTC.

from datetime import datetime, timezone, timedelta

# Cria um widget para informar a data inicial da extração.
# Define 01/12/2025 como valor padrão.
dbutils.widgets.text(
    "data_inicio",
    "2025-12-01",
    "Data inicial"
)

# Cria um widget para informar a data final da extração.
# Define 07/12/2025 como valor padrão.
dbutils.widgets.text(
    "data_fim",
    "2025-12-07",
    "Data final"
)

# Recupera os valores informados nos widgets.
data_inicio = dbutils.widgets.get("data_inicio")
data_fim = dbutils.widgets.get("data_fim")

# Converte as datas recebidas do formato texto
# para objetos de data, utilizando o padrão AAAA-MM-DD.
inicio = datetime.strptime(
    data_inicio, "%Y-%m-%d"
).date()

fim = datetime.strptime(
    data_fim, "%Y-%m-%d"
).date()

# Define o limite histórico da consulta.
# Considera uma antecedência mínima de cinco dias
# em relação à data atual em UTC.
limite_historico = (
    datetime.now(timezone.utc).date()
    - timedelta(days=5)
)

# Verifica se a data inicial é posterior à data final.
# Caso positivo, interrompe a execução.
if inicio > fim:
    raise ValueError(
        "A data inicial não pode ser maior que a final."
    )

# Verifica se a data final está dentro do intervalo
# de antecedência mínima definido para a extração.
if fim > limite_historico:
    raise ValueError(
        "Escolha uma data final com pelo menos "
        "5 dias de antecedência."
    )

# Exibe o período selecionado para a extração.
print("Período selecionado:")
print("Início:", inicio)
print("Fim:", fim)

# COMMAND ----------

# MAGIC %md
# MAGIC # Cadastro geográfico

# COMMAND ----------

# Define a lista de municípios que serão utilizados
# nas consultas meteorológicas da API Open-Meteo.
#
# Cada registro contém o código IBGE, nome do município,
# UF e coordenadas geográficas de latitude e longitude.
#
# As coordenadas identificam os pontos utilizados
# para obtenção das observações meteorológicas.

municipios = [
    {
        "municipio_id": 3550308,
        "municipio_nome": "São Paulo",
        "uf": "SP",
        "latitude": -23.5505,
        "longitude": -46.6333
    },
    {
        "municipio_id": 3543402,
        "municipio_nome": "Ribeirão Preto",
        "uf": "SP",
        "latitude": -21.1775,
        "longitude": -47.8103
    },
    {
        "municipio_id": 3509502,
        "municipio_nome": "Campinas",
        "uf": "SP",
        "latitude": -22.9056,
        "longitude": -47.0608
    },
    {
        "municipio_id": 3549805,
        "municipio_nome": "São José do Rio Preto",
        "uf": "SP",
        "latitude": -20.8113,
        "longitude": -49.3758
    }
]

# Apresenta a quantidade de municípios cadastrados
# para processamento meteorológico.
print("Municípios para consulta:", len(municipios))

# COMMAND ----------

# MAGIC %md
# MAGIC # Função de extração

# COMMAND ----------

# Define uma função responsável por consultar a API histórica
# Open-Meteo para obter informações meteorológicas de cada município.
#
# A função recebe os dados cadastrais do município e retorna
# a resposta original da API acompanhada dos metadados da consulta.

def consultar_clima(municipio):

    # Define o endpoint da API Open-Meteo para consulta
    # de informações meteorológicas históricas.
    url = (
        "https://archive-api.open-meteo.com/v1/archive"
    )

    # Configura os parâmetros da requisição.
    params = {

        # Coordenadas geográficas do município consultado.
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],

        # Período histórico definido nos parâmetros do notebook.
        "start_date": data_inicio,
        "end_date": data_fim,

        # Variáveis meteorológicas solicitadas por hora.
        "hourly": (
            "temperature_2m,"
            "precipitation,"
            "relative_humidity_2m,"
            "wind_speed_10m,"
            "weather_code"
        ),

        # Define o fuso horário utilizado nas observações.
        "timezone": "America/Sao_Paulo",

        # Define a unidade de temperatura em graus Celsius.
        "temperature_unit": "celsius",

        # Define a unidade de precipitação em milímetros.
        "precipitation_unit": "mm",

        # Define a unidade de velocidade do vento em km/h.
        "wind_speed_unit": "kmh"
    }

    # Executa a consulta utilizando a função compartilhada
    # responsável pela comunicação com as APIs.
    response = get_api_data(
        url=url,
        params=params,
        api_name="OPEN_METEO"
    )

    # Extrai os dados retornados pela API.
    data = response["data"]

    # Verifica se a resposta contém a estrutura de dados horários.
    if "hourly" not in data:
        raise ValueError(
            "Resposta sem dados horários."
        )

    # Obtém o conjunto de informações meteorológicas por hora.
    hourly = data["hourly"]

    # Verifica se a API retornou registros de horário.
    if not hourly.get("time"):
        raise ValueError(
            "A API não retornou horários."
        )

    # Retorna os dados meteorológicos e seus respectivos metadados.
    return {
        "data": data,
        "metadata": {

            # Identificação da fonte dos dados.
            "source": "OPEN_METEO",

            # Informações cadastrais do município consultado.
            "municipio_id": municipio["municipio_id"],
            "municipio_nome": municipio["municipio_nome"],
            "uf": municipio["uf"],

            # Coordenadas geográficas utilizadas na consulta.
            "latitude": municipio["latitude"],
            "longitude": municipio["longitude"],

            # Período histórico utilizado na extração.
            "data_inicio": data_inicio,
            "data_fim": data_fim,

            # Quantidade de observações horárias retornadas.
            "record_count": len(hourly["time"]),

            # Código HTTP retornado pela API.
            "status_code": response["status_code"],

            # URL efetivamente utilizada na requisição.
            "request_url": response["url"]
        }
    }

# COMMAND ----------

# MAGIC %md
# MAGIC # Pipeline de extração

# COMMAND ----------

# Importa a biblioteca time para controlar o intervalo
# entre as consultas realizadas à API.
import time

# Inicializa listas para registrar os municípios
# processados com sucesso e aqueles que apresentaram falhas.
climas_sucesso = []
climas_falha = []

# Percorre todos os municípios cadastrados para extração.
for municipio in municipios:

    # Recupera o nome do município que será consultado.
    nome = municipio["municipio_nome"]

    # Identifica o município em processamento.
    print(f"\nConsultando clima: {nome}")

    try:

        # Executa a consulta meteorológica para o município atual.
        resultado = consultar_clima(municipio)

        # Armazena a resposta original da API no Volume Bronze,
        # incluindo os metadados referentes à extração.
        file_path = save_raw_json(
            data=resultado["data"],
            entity="clima_openmeteo",
            metadata=resultado["metadata"]
        )

        # Registra o município processado com sucesso,
        # o caminho do arquivo e a quantidade de registros horários.
        climas_sucesso.append({
            "municipio": nome,
            "arquivo": file_path,
            "registros": resultado["metadata"]["record_count"]
        })

    # Captura possíveis erros durante a consulta ou armazenamento.
    except Exception as error:

        # Apresenta a descrição do erro ocorrido.
        print("Erro:", str(error))

        # Registra o município e a descrição da falha.
        climas_falha.append({
            "municipio": nome,
            "erro": str(error)
        })

    # Aguarda um segundo antes de iniciar a próxima consulta,
    # reduzindo a frequência de requisições consecutivas.
    time.sleep(1)

# Apresenta o resumo geral do processo de ingestão.
print("\n========== RESULTADO DA INGESTÃO ==========")

# Exibe a quantidade total de municípios cadastrados.
print("Municípios processados:", len(municipios))

# Exibe a quantidade de municípios consultados com sucesso.
print("Sucessos:", len(climas_sucesso))

# Exibe a quantidade de municípios que apresentaram falhas.
print("Falhas:", len(climas_falha))

# Soma a quantidade de observações horárias obtidas
# em todas as consultas realizadas com sucesso.
print(
    "Total de registros horários:",
    sum(x["registros"] for x in climas_sucesso)
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Verificando armazenamento

# COMMAND ----------

# Define o caminho do diretório utilizado para armazenar
# os arquivos JSON extraídos da API Open-Meteo.

path_clima = (
    "/Volumes/workspace/bronze/landing/"
    "clima_openmeteo/"
)

# Lista os arquivos existentes no diretório de armazenamento.
arquivos_clima = dbutils.fs.ls(path_clima)

# Apresenta a relação de arquivos encontrados.
display(arquivos_clima)

# Exibe a quantidade de arquivos identificados no diretório.
print(
    "Quantidade de arquivos:",
    len(arquivos_clima)
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Verificando estrutura JSON

# COMMAND ----------

# Verifica se existe pelo menos uma extração meteorológica
# registrada com sucesso.
if climas_sucesso:

    # Recupera o caminho do primeiro arquivo armazenado
    # durante o processo de ingestão.
    primeiro_arquivo = climas_sucesso[0]["arquivo"]

    # Lê até 15.000 caracteres do arquivo JSON selecionado.
    conteudo = dbutils.fs.head(
        primeiro_arquivo,
        15000
    )

    # Converte o conteúdo JSON para um objeto Python.
    resposta = json.loads(conteudo)

    # Apresenta o conteúdo de forma organizada,
    # facilitando a inspeção dos dados retornados pela API.
    print(
        json.dumps(
            resposta,
            indent=4,
            ensure_ascii=False
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC # Validando os arrays

# COMMAND ----------

# Recupera o conjunto de dados meteorológicos por hora
# presente na resposta JSON da API Open-Meteo.
hourly = resposta["hourly"]

# Apresenta a quantidade total de horários retornados.
print("Total de horários:", len(hourly["time"]))

# Percorre todas as variáveis meteorológicas retornadas
# pela API e apresenta a quantidade de valores de cada uma.
#
# Essa verificação permite conferir se os arrays possuem
# a estrutura esperada para o processamento posterior.
for campo, valores in hourly.items():

    print(
        campo,
        "->",
        len(valores)
    )

# COMMAND ----------

