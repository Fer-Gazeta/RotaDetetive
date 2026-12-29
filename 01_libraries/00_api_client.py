# Databricks notebook source
# MAGIC %md
# MAGIC Imports e Configurações

# COMMAND ----------

import requests
import json
import uuid
import time

from datetime import datetime, timezone
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry



# COMMAND ----------

# MAGIC %md
# MAGIC Cliente HTTP resiliente

# COMMAND ----------

def create_api_session():

    retry_strategy = Retry(
        total=5,
        connect=5,
        read=3,
        status=5,
        backoff_factor=2,
        status_forcelist=[
            429,
            500,
            502,
            503,
            504
        ],
        allowed_methods=["GET"],
        respect_retry_after_header=True
    )

    adapter = HTTPAdapter(
        max_retries=retry_strategy
    )

    session = requests.Session()

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    session.headers.update({
        "Accept": "application/json",
        "User-Agent": "RotaDetetive/1.0"
    })

    return session

# COMMAND ----------

# MAGIC %md
# MAGIC Função genérica de consulta

# COMMAND ----------

def get_api_data(
    url,
    params=None,
    api_name="API"
):

    session = create_api_session()

    try:

        response = session.get(
            url,
            params=params,
            timeout=(10, 60)
        )

        response.raise_for_status()

        data = response.json()

        if not isinstance(data, (dict, list)):
            raise ValueError(
                f"{api_name}: resposta JSON inesperada"
            )

        print(f"{api_name}: consulta realizada")
        print(f"HTTP Status: {response.status_code}")

        return {
            "data": data,
            "status_code": response.status_code,
            "url": response.url,
            "headers": dict(response.headers),
            "extracted_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

    except requests.exceptions.RequestException as error:

        raise RuntimeError(
            f"Erro HTTP em {api_name}: {error}"
        ) from error

    except ValueError as error:

        raise RuntimeError(
            f"Erro na resposta de {api_name}: {error}"
        ) from error

    finally:

        session.close()

# COMMAND ----------

# MAGIC %md
# MAGIC Função de aterrissagem dos JSONs

# COMMAND ----------

def save_raw_json(
    data,
    entity,
    metadata=None
):

    now = datetime.now(timezone.utc)

    batch_id = str(uuid.uuid4())

    base_path = (
        "/Volumes/workspace/bronze/landing/"
        f"{entity}/"
        f"year={now.year}/"
        f"month={now.month:02d}/"
        f"day={now.day:02d}/"
    )

    file_path = (
        base_path + batch_id + ".json"
    )

    metadata_path = (
        base_path + batch_id + ".metadata.json"
    )

    dbutils.fs.mkdirs(base_path)

    dbutils.fs.put(
        file_path,
        json.dumps(
            data,
            ensure_ascii=False,
            allow_nan=False
        ),
        overwrite=False
    )

    metadata_content = {
        "batch_id": batch_id,
        "entity": entity,
        "extracted_at": now.isoformat(),
        "source_file": file_path,
        "metadata": metadata or {}
    }

    dbutils.fs.put(
        metadata_path,
        json.dumps(
            metadata_content,
            ensure_ascii=False
        ),
        overwrite=False
    )

    print("Arquivo armazenado!")
    print("Entidade:", entity)
    print("Batch:", batch_id)
    print("Caminho:", file_path)

    return file_path

# COMMAND ----------

