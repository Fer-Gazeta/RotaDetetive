# Databricks notebook source
# MAGIC %md
# MAGIC Imports e Configurações

# COMMAND ----------

# Importa as bibliotecas utilizadas pelo cliente de integração
# com as APIs externas do projeto RotaDetetive.

import requests  # Realiza requisições HTTP.
import json      # Manipula dados no formato JSON.
import uuid      # Gera identificadores únicos para os lotes.
import time      # Disponibiliza funções relacionadas ao tempo.

# Importa recursos para trabalhar com datas e horários,
# incluindo o padrão de horário UTC.
from datetime import datetime, timezone

# Importa componentes para configurar conexões HTTP
# e estratégias de repetição automática de requisições.
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# COMMAND ----------

# MAGIC %md
# MAGIC Cliente HTTP resiliente

# COMMAND ----------

# Define uma função responsável por criar uma sessão HTTP
# com estratégia de novas tentativas em caso de falhas.

def create_api_session():

    # Configura a estratégia de repetição das requisições.
    retry_strategy = Retry(

        # Quantidade máxima de tentativas para diferentes falhas.
        total=5,
        connect=5,
        read=3,
        status=5,

        # Define o intervalo progressivo entre as tentativas.
        backoff_factor=2,

        # Códigos HTTP que permitem uma nova tentativa.
        status_forcelist=[
            429,  # Muitas requisições.
            500,  # Erro interno do servidor.
            502,  # Gateway inválido.
            503,  # Serviço indisponível.
            504   # Tempo limite do gateway.
        ],

        # Limita as novas tentativas ao método GET.
        allowed_methods=["GET"],

        # Respeita o tempo de espera informado pelo servidor.
        respect_retry_after_header=True
    )

    # Cria um adaptador HTTP utilizando a estratégia configurada.
    adapter = HTTPAdapter(
        max_retries=retry_strategy
    )

    # Inicializa uma sessão HTTP.
    session = requests.Session()

    # Associa o adaptador às conexões HTTPS e HTTP.
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    # Define cabeçalhos padrão para as requisições.
    session.headers.update({
        "Accept": "application/json",
        "User-Agent": "RotaDetetive/1.0"
    })

    # Retorna a sessão configurada para utilização nas consultas.
    return session

# COMMAND ----------

# MAGIC %md
# MAGIC Função genérica de consulta

# COMMAND ----------

# ============================================================
# BLOCO 3 - FUNÇÃO GENÉRICA DE CONSULTA ÀS APIs
# ============================================================
# Cria uma função reutilizável para consultar diferentes APIs
# por meio de requisições HTTP GET.

def get_api_data(
    url,
    params=None,
    api_name="API"
):

    # Inicializa uma sessão HTTP com as configurações
    # de resiliência definidas anteriormente.
    session = create_api_session()

    try:

        # Executa a requisição GET para o endpoint informado.
        # Define limites de tempo para conexão e leitura da resposta.
        response = session.get(
            url,
            params=params,
            timeout=(10, 60)
        )

        # Verifica se a resposta HTTP apresentou algum erro.
        response.raise_for_status()

        # Converte o conteúdo retornado pela API para JSON.
        data = response.json()

        # Valida se a estrutura recebida é um dicionário ou lista.
        if not isinstance(data, (dict, list)):
            raise ValueError(
                f"{api_name}: resposta JSON inesperada"
            )

        # Exibe informações sobre a consulta realizada.
        print(f"{api_name}: consulta realizada")
        print(f"HTTP Status: {response.status_code}")

        # Retorna os dados e informações de rastreabilidade
        # da consulta realizada.
        return {
            "data": data,
            "status_code": response.status_code,
            "url": response.url,
            "headers": dict(response.headers),

            # Registra a data e hora da extração em UTC.
            "extracted_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

    # Captura erros relacionados à comunicação HTTP.
    except requests.exceptions.RequestException as error:

        # Lança um erro identificando a API que apresentou falha.
        raise RuntimeError(
            f"Erro HTTP em {api_name}: {error}"
        ) from error

    # Captura erros relacionados à interpretação ou validação
    # da resposta recebida da API.
    except ValueError as error:

        raise RuntimeError(
            f"Erro na resposta de {api_name}: {error}"
        ) from error

    finally:

        # Encerra a sessão HTTP após a conclusão da consulta,
        # independentemente de sucesso ou falha.
        session.close()

# COMMAND ----------

# MAGIC %md
# MAGIC Função de aterrissagem dos JSONs

# COMMAND ----------

# Cria uma função responsável por armazenar os dados recebidos
# das APIs em arquivos JSON no Volume de landing da camada Bronze.
#
# Também registra metadados para identificação e rastreabilidade
# de cada lote de extração.

def save_raw_json(
    data,
    entity,
    metadata=None
):

    # Obtém a data e hora atual no padrão UTC.
    now = datetime.now(timezone.utc)

    # Gera um identificador único para o lote de processamento.
    batch_id = str(uuid.uuid4())

    # Define a estrutura de diretórios de armazenamento,
    # organizando os arquivos por entidade e data de extração.
    base_path = (
        "/Volumes/workspace/bronze/landing/"
        f"{entity}/"
        f"year={now.year}/"
        f"month={now.month:02d}/"
        f"day={now.day:02d}/"
    )

    # Define o caminho do arquivo que armazenará os dados brutos.
    file_path = (
        base_path + batch_id + ".json"
    )

    # Define o caminho do arquivo complementar de metadados.
    metadata_path = (
        base_path + batch_id + ".metadata.json"
    )

    # Cria os diretórios necessários caso ainda não existam.
    dbutils.fs.mkdirs(base_path)

    # Serializa os dados para JSON e grava o arquivo no Volume.
    # Preserva caracteres especiais e impede valores NaN.
    # overwrite=False evita sobrescrever arquivos existentes.
    dbutils.fs.put(
        file_path,
        json.dumps(
            data,
            ensure_ascii=False,
            allow_nan=False
        ),
        overwrite=False
    )

    # Monta a estrutura de metadados do lote de extração.
    metadata_content = {
        "batch_id": batch_id,
        "entity": entity,
        "extracted_at": now.isoformat(),
        "source_file": file_path,
        "metadata": metadata or {}
    }

    # Serializa e grava os metadados em um arquivo JSON separado.
    dbutils.fs.put(
        metadata_path,
        json.dumps(
            metadata_content,
            ensure_ascii=False
        ),
        overwrite=False
    )

    # Exibe informações para acompanhamento do armazenamento.
    print("Arquivo armazenado!")
    print("Entidade:", entity)
    print("Batch:", batch_id)
    print("Caminho:", file_path)

    # Retorna o caminho do arquivo bruto armazenado.
    return file_path

# COMMAND ----------

