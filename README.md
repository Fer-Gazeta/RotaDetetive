# RotaDetetive — Pipeline de Engenharia de Dados

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=flat)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-blue?style=flat)

## 1. Visão geral

O **RotaDetetive** é um projeto de Engenharia de Dados desenvolvido no Databricks, com o objetivo de integrar informações geográficas, dados de rotas e informações meteorológicas para construir uma base analítica.

A solução combina dados de diferentes APIs REST, aplicando processos de ingestão, transformação, padronização, qualidade e modelagem analítica.

O projeto utiliza a arquitetura Medallion (Bronze, Silver e Gold), com armazenamento em Delta Lake e governança por meio do Unity Catalog.

## 2. Problema de negócio

A análise de deslocamentos entre municípios pode ser enriquecida pela combinação de informações geográficas e condições meteorológicas.

O projeto busca responder perguntas como:

- Quais rotas apresentam as maiores distâncias?
- Qual é a duração estimada dos deslocamentos?
- Como as condições meteorológicas variam entre os municípios?
- Qual é a relação entre as informações climáticas de origem e destino?
- Como disponibilizar essas informações em uma estrutura analítica organizada?

## 3. Fontes de dados — APIs REST

O pipeline consome três fontes externas:

| API | Dados utilizados | Finalidade |
|---|---|---|
| IBGE | Municípios e informações geográficas | Identificação dos municípios |
| OSRM | Distâncias e duração estimada das rotas | Análise de deslocamentos |
| Open-Meteo | Temperatura, precipitação, umidade, vento e condições meteorológicas | Enriquecimento climático |

### Endpoints utilizados

- IBGE: `https://servicodados.ibge.gov.br/`
- OSRM: `https://router.project-osrm.org/`
- Open-Meteo: `https://archive-api.open-meteo.com/v1/archive`

As integrações são realizadas por requisições HTTP, com respostas estruturadas em JSON.

## 4. Arquitetura de dados — Medallion

O projeto utiliza três camadas de processamento:

### Bronze — Dados brutos

Responsável pela ingestão e armazenamento dos dados originais.

Principais tabelas:

- `workspace.bronze.brz_municipios`
- `workspace.bronze.brz_rotas`
- `workspace.bronze.brz_clima`

Os arquivos de origem são armazenados em um Unity Catalog Volume, com identificação de arquivos e lotes de ingestão.

### Silver — Dados tratados

Responsável pela limpeza, padronização, normalização e deduplicação.

Principais tabelas:

- `workspace.silver.slv_municipios`
- `workspace.silver.slv_rotas`
- `workspace.silver.slv_clima_horario`

### Gold — Dados analíticos

Responsável pela modelagem e disponibilização de informações para análises e dashboards.

Principais tabelas:

- `workspace.gold.dim_municipio`
- `workspace.gold.dim_data`
- `workspace.gold.fato_rota_clima`
- `workspace.gold.agg_ranking_rotas`
- `workspace.gold.agg_clima_municipio`
- `workspace.gold.agg_clima_diario`

Tabelas complementares de auditoria e documentação também são mantidas na camada Gold.

## 5. Modelo de dados — Gold

A camada Gold disponibiliza estruturas analíticas organizadas em dimensões, tabela fato e tabelas agregadas, permitindo análises geográficas, temporais, meteorológicas e de rotas.

### 5.1 Dimensões

**dim_municipio**

Dimensão geográfica com informações dos municípios brasileiros.

Principais atributos:
- municipio_id
- municipio_nome
- uf_sigla
- uf_nome
- regiao_nome
- mesorregiao_nome
- microrregiao_nome

**dim_data**

Dimensão calendário utilizada para análises temporais.

Principais atributos:
- data_id
- data
- ano
- mes
- nome_mes
- trimestre
- dia
- dia_semana
- dia_semana_numero

### 5.2 Tabela fato

**fato_rota_clima**

Integra informações de rotas calculadas pelo OSRM com observações meteorológicas dos municípios de origem e destino.

A granularidade pretendida é uma combinação de rota e horário de observação meteorológica.

Principais indicadores e atributos:
- origem_id e destino_id
- data_hora e data_id
- distancia_km
- duracao_minutos
- temperatura_origem e temperatura_destino
- precipitacao_origem e precipitacao_destino
- umidade_origem e umidade_destino
- vento_origem e vento_destino
- velocidade_media_estimada_kmh
- precipitacao_media_mm
- diferenca_temperatura

A velocidade média é calculada matematicamente com base na distância e duração estimada pelo OSRM, não representando uma medição real de deslocamento.

### 5.3 Tabelas agregadas

| Tabela | Descrição |
|---|---|
| agg_ranking_rotas | Ranking de rotas por distância e duração estimada. |
| agg_clima_municipio | Indicadores meteorológicos agrupados por município. |
| agg_clima_diario | Indicadores meteorológicos agrupados por município e dia. |

### 5.4 Relacionamentos lógicos

O modelo utiliza as seguintes chaves de relacionamento:

- dim_municipio.municipio_id com fato_rota_clima.origem_id.
- dim_municipio.municipio_id com fato_rota_clima.destino_id.
- dim_data.data_id com fato_rota_clima.data_id.

Esses relacionamentos representam a estrutura lógica do modelo analítico.

### 5.5 Fluxo analítico

Os dados tratados na Silver são utilizados para construir as dimensões, a tabela fato e as agregações da Gold, disponibilizando informações para consultas SQL e dashboards no Databricks AI/BI.

## 6. Orquestração — Databricks Workflows

A execução do pipeline é automatizada por meio do Databricks Workflows.

O fluxo de tarefas segue esta sequência:

1. INGEST_IBGE
2. INGEST_OSRM
3. INGEST_OPENMETEO
4. LOAD_BRONZE
5. TRANSFORM_SILVER
6. BUILD_GOLD
7. DATA_QUALITY

As três tarefas de ingestão são executadas antes do carregamento Bronze. As demais etapas respeitam as dependências definidas no Workflow.

O agendamento foi configurado para execução diária às 06:00, no fuso horário `America/Sao_Paulo`.

## 7. Qualidade dos dados

O projeto implementa verificações de qualidade para aumentar a confiabilidade dos dados analíticos.

Entre as validações realizadas:

- Verificação de campos obrigatórios.
- Identificação de registros duplicados.
- Validação de distâncias e durações.
- Verificação de temperaturas nulas.
- Integridade referencial entre fatos e dimensões.
- Registro de auditoria das verificações.

As informações de qualidade são armazenadas em tabelas específicas da camada Gold.

## 8. Tecnologias utilizadas

- Python
- SQL
- PySpark
- Databricks
- Apache Spark
- Delta Lake
- Unity Catalog
- REST APIs
- Databricks Workflows
- Databricks AI/BI Dashboards
- Git e GitHub

## 9. Estrutura do repositório

```text
RotaDetetive/
│
├── 00_Config/
├── 01_libraries/
├── 02_ingestion/
├── 03_bronze/
├── 04_silver/
├── 05_gold/
├── 06_maintenance/
├── 07_data_quality/
└── 08_documentation/
```

Os notebooks estão organizados por responsabilidade e etapa de processamento.

## 10. Instruções de execução

### Pré-requisitos

- Acesso a um workspace Databricks.
- Unity Catalog habilitado.
- Permissões para criação e utilização de schemas, tabelas e volumes.
- Notebooks e bibliotecas necessários ao projeto.

### Sequência de execução

A execução pode ser realizada por meio do Databricks Workflow ou manualmente, respeitando a ordem das dependências:

1. Executar as ingestões das APIs.
2. Carregar os dados na camada Bronze.
3. Transformar os dados na camada Silver.
4. Construir o modelo analítico Gold.
5. Executar as verificações de qualidade.

Os nomes e caminhos dos notebooks devem seguir a estrutura disponibilizada neste repositório.

## 11. Evidências do projeto

### Arquitetura Medallion

![Arquitetura Medallion](docs/arquitetura_medallion.png)

### Databricks Workflow

**DAG — Dependências das tarefas**

![Workflow DAG](evidencias/workflow_dag.PNG)

**Execução concluída com sucesso**

![Workflow Succeeded](evidencias/workflow_execucao_sucesso.PNG)

A execução demonstrada apresenta:
- Status: Succeeded
- Tarefas concluídas: 7 de 7
- Duração: 3 minutos e 22 segundos
- Consultas executadas: 173
- Linhas lidas: 38.771
- Linhas gravadas: 2.864

## 12. Considerações finais

O RotaDetetive demonstra a aplicação prática de conceitos de Engenharia de Dados, integração de APIs REST, processamento distribuído, arquitetura Medallion, modelagem analítica e orquestração de pipelines.

O projeto foi desenvolvido com foco em organização, rastreabilidade, qualidade dos dados e disponibilização de informações para análise.

---

**Projeto:** RotaDetetive  
**Área:** Engenharia de Dados  
**Plataforma:** Databricks  
**Arquitetura:** Medallion (Bronze, Silver e Gold)
