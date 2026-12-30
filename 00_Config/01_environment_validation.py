# Databricks notebook source
# MAGIC %md
# MAGIC # Identificação e validação do ambiente

# COMMAND ----------

# ============================================================
# BLOCO 1 - VALIDAÇÃO DO AMBIENTE DATabricks
# ============================================================
# Exibe a identificação do projeto e verifica as configurações
# básicas da sessão Spark.

# Consulta a versão do Spark, o catálogo e o schema atualmente
# selecionados no Unity Catalog.

# Essa validação permite confirmar se o notebook está conectado
# ao ambiente esperado antes de iniciar os testes.

print("=================================")
print(" ROTADETETIVE - ENVIRONMENT CHECK")
print("=================================")

print(f"Spark Version: {spark.version}")
print(f"Catalog: {spark.sql('SELECT CURRENT_CATALOG()').first()[0]}")
print(f"Schema: {spark.sql('SELECT CURRENT_SCHEMA()').first()[0]}")
print("Ambiente inicializado com sucesso!")

# COMMAND ----------

# ============================================================
# BLOCO 2 - DEFINIÇÃO DO CAMINHO DE ARMAZENAMENTO
# ============================================================
# Define o caminho do Volume no Unity Catalog que será utilizado
# para realizar os testes de armazenamento do projeto.
# O diretório corresponde à área de landing da camada Bronze.

volume_path = "/Volumes/workspace/bronze/landing/"

# Monta o caminho completo do arquivo utilizado no teste.
test_path = volume_path + "teste_ambiente.txt"

# ============================================================
# TESTE DE ARMAZENAMENTO
# ============================================================
# Verifica se o notebook possui permissão para gravar, ler
# e remover arquivos no Volume configurado.

# Escreve um arquivo de teste no Volume.
# O parâmetro True permite sobrescrever o arquivo caso já exista.
dbutils.fs.put(
    test_path,
    "RotaDetetive - Teste de armazenamento",
    True
)

# Confirma que a gravação foi realizada.
print("Arquivo gravado com sucesso!")

# Realiza a leitura do conteúdo do arquivo criado.
content = dbutils.fs.head(test_path)

# Exibe o conteúdo recuperado para validar a leitura.
print("Conteúdo:", content)

# Remove o arquivo temporário utilizado no teste.
# Essa remoção evita manter arquivos desnecessários no Volume.
dbutils.fs.rm(test_path)

# COMMAND ----------

# MAGIC %md
# MAGIC # Criação da função de teste das APIs

# COMMAND ----------

# Importa a biblioteca Requests, utilizada para realizar
# requisições HTTP aos serviços externos.

import requests

# Cria uma função reutilizável para testar a comunicação
# com diferentes APIs, recebendo nome, URL e parâmetros opcionais.
def test_api(name, url, params=None):

    # Identifica no resultado qual API está sendo testada.
    print(f"\nTestando API: {name}")

    try:

        # Realiza uma requisição HTTP GET para o endereço informado.
        # Define um tempo máximo de espera de 30 segundos.
        response = requests.get(
            url,
            params=params,
            timeout=30
        )

        # Verifica se a resposta HTTP retornou algum erro.
        response.raise_for_status()

        # Converte a resposta recebida para o formato JSON.
        data = response.json()

        # Exibe o código HTTP e confirma a conexão.
        print("Status HTTP:", response.status_code)
        print("Conexão: OK")

        # Informa o tipo de estrutura retornada pela API.
        print("Tipo de resposta:", type(data).__name__)

        # Se a resposta for um dicionário, apresenta até 10 campos.
        if isinstance(data, dict):
            print("Campos:", list(data.keys())[:10])

        # Se a resposta for uma lista, apresenta a quantidade
        # de registros retornados.
        elif isinstance(data, list):
            print("Quantidade de registros:", len(data))

        # Retorna os dados recebidos para utilização posterior.
        return data

    # Captura erros relacionados à comunicação HTTP,
    # como falhas de conexão, timeout e respostas HTTP inválidas.
    except requests.exceptions.RequestException as error:

        print("Falha na conexão:", str(error))

    # Captura erros ocorridos durante a interpretação do JSON.
    except ValueError as error:

        print("Falha ao interpretar JSON:", str(error))

    # Retorna None quando a consulta não consegue obter
    # ou interpretar os dados corretamente.
    return None

# COMMAND ----------

# MAGIC %md
# MAGIC # Teste da API IBGE

# COMMAND ----------

# Executa a função de validação para consultar a API do IBGE.
# O endpoint utilizado retorna informações do município
# identificado pelo código 3550308.

ibge_data = test_api(
    name="IBGE",
    url="https://servicodados.ibge.gov.br/api/v1/localidades/municipios/3550308"
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Teste da API Open-Meteo

# COMMAND ----------

# Executa a função de validação para consultar informações
# meteorológicas de uma localização geográfica.
#
# Os parâmetros definem as coordenadas, as variáveis climáticas
# solicitadas e o período de previsão de um dia.

clima_data = test_api(
    name="Open-Meteo",
    url="https://api.open-meteo.com/v1/forecast",
    params={
        # Coordenadas geográficas da localização consultada.
        "latitude": -23.5505,
        "longitude": -46.6333,

        # Variáveis meteorológicas atuais.
        "current": "temperature_2m,precipitation,wind_speed_10m",

        # Variáveis meteorológicas por hora.
        "hourly": "temperature_2m,precipitation",

        # Define a quantidade de dias da previsão.
        "forecast_days": 1
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Teste da API OSRM

# COMMAND ----------

# Executa a função de validação para consultar a API OSRM,
# responsável pelo cálculo de rotas entre coordenadas geográficas.
#
# O endpoint utiliza o perfil de deslocamento por veículo.
# O parâmetro overview=false evita retornar a geometria completa
# da rota, reduzindo o volume da resposta.

osrm_data = test_api(
    name="OSRM",
    url="https://router.project-osrm.org/route/v1/driving/-46.6333,-23.5505;-47.8103,-21.1775",
    params={
        "overview": "false"
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Consolidação dos resultados

# COMMAND ----------

# Cria um dicionário para registrar o resultado de cada API.
# Quando a variável contém dados diferentes de None, o teste
# é considerado bem-sucedido.

results = {
    "IBGE": ibge_data is not None,
    "OPEN_METEO": clima_data is not None,
    "OSRM": osrm_data is not None
}

# Exibe o título do relatório de validação.
print("\n===== RESULTADO DOS TESTES =====")

# Percorre os resultados de cada API e apresenta seu status.
for api, status in results.items():

    # Exibe OK para conexões bem-sucedidas ou FALHA
    # quando a consulta não retornou dados.
    print(
        f"{api}: {'OK' if status else 'FALHA'}"
    )

# Apresenta a quantidade de APIs disponíveis
# em relação ao total de APIs testadas.
print("\nAPIs disponíveis:",
      sum(results.values()),
      "de",
      len(results))

# COMMAND ----------

