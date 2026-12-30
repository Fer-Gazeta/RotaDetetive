# Databricks notebook source
# MAGIC %md
# MAGIC # Importando biblioteca compartilhada

# COMMAND ----------

# Executa o notebook de biblioteca compartilhada para reutilizar
# as funções de consulta às APIs e armazenamento dos dados brutos.
#
# Disponibiliza as funções get_api_data() e save_raw_json()
# para utilização durante o processo de ingestão das rotas.

%run ../01_libraries/00_api_client

# COMMAND ----------

# MAGIC %md
# MAGIC # Cadastro dos municípios

# COMMAND ----------

# Define uma lista de municípios que serão utilizados
# como referência para a construção das rotas.

# Cada município possui seu código IBGE, nome, UF
# e coordenadas geográficas de latitude e longitude.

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

# Exibe a quantidade de municípios cadastrados.
print("Municípios cadastrados:", len(municipios))

# COMMAND ----------

# MAGIC %md
# MAGIC # Definição das rotas

# COMMAND ----------

# Define os pares de municípios que serão utilizados
# nas consultas de cálculo de rotas.

# Cada tupla representa uma rota composta por origem e destino,
# identificados pelos respectivos códigos IBGE.

rotas = [
    ("3550308", "3543402"),
    ("3550308", "3509502"),
    ("3550308", "3549805"),
    ("3509502", "3543402"),
    ("3543402", "3549805")
]

# Cria um dicionário indexado pelo código IBGE do município.
# Essa estrutura permite recuperar rapidamente os dados
# de origem e destino durante as consultas.
municipios_dict = {
    str(m["municipio_id"]): m
    for m in municipios
}

# Exibe a quantidade total de rotas cadastradas.
print("Total de rotas:", len(rotas))

# COMMAND ----------

# MAGIC %md
# MAGIC # Função de consulta de rota OSRM

# COMMAND ----------

# Define uma função responsável por consultar a API OSRM
# utilizando as coordenadas geográficas dos municípios.

# A função retorna os dados da rota e informações de
# rastreabilidade da consulta realizada.

def consultar_rota_osrm(
    origem,
    destino
):

    # Recupera os dados cadastrais do município de origem
    # e do município de destino utilizando seus códigos IBGE.
    municipio_origem = municipios_dict[origem]
    municipio_destino = municipios_dict[destino]

    # Monta a sequência de coordenadas no padrão exigido
    # pela API OSRM: longitude, latitude.
    # Origem e destino são separados por ponto e vírgula.
    coordenadas = (
        f"{municipio_origem['longitude']},"
        f"{municipio_origem['latitude']};"
        f"{municipio_destino['longitude']},"
        f"{municipio_destino['latitude']}"
    )

    # Monta o endpoint da API OSRM para consulta de rotas
    # utilizando o perfil de deslocamento por veículo.
    url = (
        "https://router.project-osrm.org/"
        f"route/v1/driving/{coordenadas}"
    )

    # Define os parâmetros da consulta.
    params = {
        # Retorna uma geometria simplificada da rota.
        "overview": "simplified",

        # Define o formato da geometria como GeoJSON.
        "geometries": "geojson",

        # Desabilita o detalhamento individual das etapas.
        "steps": "false",

        # Desabilita o retorno de rotas alternativas.
        "alternatives": "false"
    }

    # Executa a consulta utilizando a função compartilhada
    # de comunicação com APIs.
    response = get_api_data(
        url=url,
        params=params,
        api_name="OSRM"
    )

    # Extrai o conteúdo JSON retornado pela API.
    data = response["data"]

    # Verifica se a API informou que a consulta foi concluída
    # corretamente. O código esperado é Ok.
    if data.get("code") != "Ok":
        raise ValueError(
            f"OSRM retornou: {data.get('code')}"
        )

    # Verifica se a resposta contém pelo menos uma rota.
    if not data.get("routes"):
        raise ValueError("Nenhuma rota encontrada.")

    # Retorna os dados da rota e os metadados da consulta.
    return {
        "data": data,
        "metadata": {

            # Identificação do município de origem.
            "origem_id": origem,
            "origem_nome": municipio_origem["municipio_nome"],

            # Identificação do município de destino.
            "destino_id": destino,
            "destino_nome": municipio_destino["municipio_nome"],

            # Código HTTP retornado pela API.
            "status_code": response["status_code"],

            # URL efetivamente utilizada na requisição.
            "request_url": response["url"]
        }
    }

# COMMAND ----------

# MAGIC %md
# MAGIC # Execução das consultas e armazenamento

# COMMAND ----------

# Importa a biblioteca time para controlar o intervalo
# entre as consultas realizadas à API.
import time

# Inicializa listas para armazenar os resultados
# das consultas realizadas com sucesso e das que falharam.
rotas_sucesso = []
rotas_falha = []

# Percorre todas as combinações de origem e destino cadastradas.
for origem, destino in rotas:

    # Recupera os nomes dos municípios para identificação
    # das consultas e apresentação dos resultados.
    origem_nome = municipios_dict[origem]["municipio_nome"]
    destino_nome = municipios_dict[destino]["municipio_nome"]

    # Exibe a rota que será consultada.
    print(
        f"\nConsultando: {origem_nome} -> {destino_nome}"
    )

    try:

        # Executa a consulta da rota utilizando a função
        # consultar_rota_osrm().
        resultado = consultar_rota_osrm(
            origem,
            destino
        )

        # Armazena os dados brutos retornados pela API OSRM
        # no Volume Bronze, juntamente com seus metadados.
        file_path = save_raw_json(
            data=resultado["data"],
            entity="rotas_osrm",
            metadata=resultado["metadata"]
        )

        # Registra a rota na lista de consultas bem-sucedidas,
        # incluindo os municípios e o caminho do arquivo gerado.
        rotas_sucesso.append({
            "origem": origem_nome,
            "destino": destino_nome,
            "arquivo": file_path
        })

    # Captura possíveis erros durante a consulta ou gravação.
    except Exception as error:

        # Exibe a descrição da falha encontrada.
        print("Falha:", str(error))

        # Registra os dados da rota que apresentou erro.
        rotas_falha.append({
            "origem": origem_nome,
            "destino": destino_nome,
            "erro": str(error)
        })

    # Aguarda um segundo antes de iniciar a próxima consulta,
    # reduzindo a frequência de requisições consecutivas.
    time.sleep(1)

# Apresenta o resumo geral da execução.
print("\n========== RESULTADO ==========")

# Exibe a quantidade de rotas armazenadas com sucesso.
print("Sucessos:", len(rotas_sucesso))

# Exibe a quantidade de rotas que apresentaram falhas.
print("Falhas:", len(rotas_falha))

# COMMAND ----------

# MAGIC %md
# MAGIC # Validação dos arquivos armazenados

# COMMAND ----------

# Define o caminho do diretório utilizado para armazenar
# os arquivos JSON das rotas consultadas na API OSRM.

path_osrm = (
    "/Volumes/workspace/bronze/landing/rotas_osrm/"
)

# Lista os arquivos existentes no diretório de armazenamento.
arquivos_osrm = dbutils.fs.ls(path_osrm)

# Exibe a quantidade de arquivos encontrados.
print("Arquivos encontrados:", len(arquivos_osrm))

# Apresenta a listagem dos arquivos armazenados.
display(arquivos_osrm)

# COMMAND ----------

# MAGIC %md
# MAGIC # Inspeção do JSON armazenado

# COMMAND ----------

# Verifica se existe pelo menos uma rota armazenada com sucesso.
if rotas_sucesso:

    # Recupera o caminho do arquivo referente à primeira
    # rota registrada como bem-sucedida.
    primeiro_arquivo = rotas_sucesso[0]["arquivo"]

    # Lê os primeiros 10.000 caracteres do arquivo armazenado.
    conteudo = dbutils.fs.head(
        primeiro_arquivo,
        10000
    )

    # Converte o conteúdo JSON para um objeto Python.
    resposta = json.loads(conteudo)

    # Exibe o JSON de forma organizada para facilitar
    # a análise da estrutura retornada pela API.
    print(
        json.dumps(
            resposta,
            indent=4,
            ensure_ascii=False
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC # Extração dos indicadores da rota

# COMMAND ----------

# Recupera o primeiro registro da lista de rotas retornada
# pela API OSRM.
rota = resposta["routes"][0]

# Apresenta a distância total da rota em metros.
print("Distância (metros):", rota["distance"])

# Apresenta a duração estimada da rota em segundos.
print("Duração (segundos):", rota["duration"])

# Apresenta o tipo de geometria utilizado para representar
# espacialmente o percurso retornado pela API.
print("Geometria:", rota["geometry"]["type"])

# COMMAND ----------

