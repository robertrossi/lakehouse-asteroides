# NEO Risk Lakehouse: Relatório Executivo & Técnico (2025)

Pipeline medalhão completo no **Databricks** sobre Objetos Próximos à Terra (NEOs) da API pública **NASA NeoWs**, com credenciais protegidas via **Databricks Secrets**, governança no **Unity Catalog**, **3 regras de Data Quality** do dado real, `MERGE` idempotente (`0 linhas na reexecução`), reconciliação de volumetria (`822 = 822 = 822`), orquestração como código via **Databricks Asset Bundles** (`databricks.yml`).


![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?style=flat-square&logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Serverless-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20%26%20CDF-00ADD8?style=flat-square)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governan%C3%A7a-1B3139?style=flat-square)
![DAB](https://img.shields.io/badge/Databricks%20Asset%20Bundles-IaC-2EA44F?style=flat-square)


Pipeline de Engenharia de Dados ponta a ponta construído no **Databricks** seguindo a arquitetura **Medalhão (Bronze, Silver e Gold)**, governado pelo **Unity Catalog**, versionado no **GitHub** e orquestrado como código via **Databricks Asset Bundles (DAB)**.

**Links rápidos:** [Mapa de Evidências](#mapa-de-evid%C3%AAncias-requisitos-da-entrega) · [Arquitetura](#2-arquitetura-do-pipeline-e-orquestra%C3%A7%C3%A3o-databricksyml) · [Decisões de Engenharia](#3-decis%C3%B5es-de-engenharia-gr%C3%A3o-chave-vers%C3%A3o-escopo-e-data-quality) · [Insights de 2025](#4-principais-insights-e-reconcilia%C3%A7%C3%A3o-entre-camadas) · [Como Reproduzir](#7-como-reproduzir)·
[relatório interativo publicado no GitHub Pages](https://robertrossi.github.io/lakehouse-asteroides/).

---

## Perguntas de Negócio

> *Qual é a frequência mensal de aproximações de Objetos Próximos à Terra (NEOs) no 1º semestre de 2025, qual percentual representa risco potencial (`is_potentially_hazardous_asteroid`) e quais asteroides passaram mais próximos da Terra em distâncias lunares com maior nível de alerta?*

---

## Mapa de Evidências (Requisitos da Entrega)

| # | Requisito da Aula 5 | Onde conferir no repositório |
| :-: | :--- | :--- |
| **1** | Catálogo próprio, schemas e volumes | [`notebooks/bronze_ingestao.ipynb`](notebooks/bronze_ingestao.ipynb) (Célula 1: `asteroides.bronze/silver/gold` + volumes `landing` e `checkpoints`) |
| **2** | Extração para Landing conferida contra API | [`notebooks/bronze_ingestao.ipynb`](notebooks/bronze_ingestao.ipynb) (conferência de `element_count` antes de gravar 26 JSONs = **822 eventos**) |
| **3** | Bronze parametrizada (widget `trimestre`) | [`notebooks/bronze_ingestao.ipynb`](notebooks/bronze_ingestao.ipynb) + [`databricks.yml`](databricks.yml) (caminhos, checkpoints e tabelas derivados de `Q1`/`Q2`) |
| **4** | Silver com contrato, `COMMENT` e `MERGE` idempotente | [`notebooks/03_silver.ipynb`](notebooks/03_silver.ipynb) (`COMMENT` em todas as colunas + condição de versão no `MERGE`: 2º `MERGE` = **0 linhas mexidas**) |
| **5** | Pelo menos 3 regras de Data Quality do dado real | [`notebooks/03_silver.ipynb`](notebooks/03_silver.ipynb) (3 regras auditadas individualmente com contagem de violações e decisão escrita) |
| **6** | Pelo menos 2 tabelas Gold com conferência | [`notebooks/04_gold.ipynb`](notebooks/04_gold.ipynb) (`resumo_mensal_risco` e `ranking_asteroides_perigosos` + `COMMENT` + conferência **822 = 822 = 822**) |
| **7** | Repositório público com commits incrementais | Histórico Git na branch `main` (conectado via Databricks Git Folder) |
| **8** | Job no bundle DAB com execução completa | [`databricks.yml`](databricks.yml) (`pipeline_asteroides` com 5 tasks, parâmetros e `depends_on` — **5/5 `Succeeded`**) |
| **9** | README completo (API, pergunta, grão, chave, versão, escopo) | Seção [Decisões de Engenharia](#3-decis%C3%B5es-de-engenharia-gr%C3%A3o-chave-vers%C3%A3o-escopo-e-data-quality) abaixo |
| **10** | Chave de API protegida (zero exposição no Git) | `dbutils.secrets.get(scope="nasa", key="api_key")` + [`scripts/validate_repo.py`](scripts/validate_repo.py) + [`.gitignore`](.gitignore) |
---

## 1. Fonte de Dados e Segurança

- **API Utilizada:** [NASA NeoWs — Near Earth Object Web Service](https://api.nasa.gov/) (`/neo/rest/v1/feed`).
- **Gestão de Credenciais:** Chave de API armazenada exclusivamente no **Databricks Secrets** (`scope="nasa"`, `key="api_key"`), sem exposição no código ou no histórico do Git (validado pelo script [`scripts/validate_repo.py`](scripts/validate_repo.py)).
- **Resiliência na Extração:** Requisições fatiadas em janelas de 7 dias (limite da API), com *backoff exponencial* para erros transitórios (`429` / `5xx`) e validação de contagem (`element_count`) antes da gravação byte a byte no volume `landing`.

---

## 2. Arquitetura do Pipeline e Orquestração (`databricks.yml`)

```mermaid
flowchart LR
    A["Databricks Secrets<br/>nasa / api_key"] --> B["API NASA NeoWs<br/>/neo/rest/v1/feed"]
    B --> C[("Volume Landing<br/>26 JSONs · 822 eventos")]
    C --> D1["bronze_q1<br/>Auto Loader · 413"]
    C --> D2["bronze_q2<br/>Auto Loader · 409"]
    D1 --> E1["silver_q1<br/>MERGE · 413"]
    D2 --> E2["silver_q2<br/>MERGE · +409"]
    E1 --> E2
    E2 --> F[("asteroides.silver.aproximacoes<br/>822 registros únicos")]
    F --> G1[("gold.resumo_mensal_risco<br/>6 meses · soma = 822")]
    F --> G2[("gold.ranking_asteroides_perigosos<br/>822 classificados")]
```

- **Orquestração como Código (`databricks.yml`):**
  - `bronze_q1` e `bronze_q2` executam **em paralelo**, cada uma com seu próprio diretório e `checkpoint` isolado (prevenindo `LOCATION_OVERLAP`).
  - `silver_q1` e `silver_q2` executam **em sequência** (`depends_on`) para evitar conflitos de concorrência (`ConcurrentAppendException`) durante o `MERGE INTO` na mesma tabela Delta.
  - `gold` consolida e reconcilia as duas tabelas analíticas após a conclusão da Silver.

---

## 3. Decisões de Engenharia (Grão, Chave, Versão, Escopo e Data Quality)

- **Grão da Silver:** Uma linha por aproximação única de um asteroide na Terra (`neo_id` + `data_aproximacao`).
- **Chave Natural, Versão e Idempotência:** Chave primária lógica `(neo_id, data_aproximacao)`. Na deduplicação (`Window.partitionBy`) e no `MERGE INTO`, aplica-se a condição `source.timestamp_aproximacao_ms > target.timestamp_aproximacao_ms` com **Change Data Feed** (`delta.enableChangeDataFeed = true`) ativo. Na reexecução idempotente, o `MERGE` registra **0 linhas afetadas** (`num_affected_rows = 0`, `num_updated_rows = 0`, `num_inserted_rows = 0`).
- **Decisão de Escopo:** Preservadas todas as **822 aproximações** válidas registradas no feed da NASA para Q1 e Q2 de 2025 na Silver; a classificação em faixas de alerta operacional (`Crítico`, `Alto`, `Moderado`, `Baixo`) é aplicada na camada Gold.
- **Regras de Data Quality (Silver):**
  1. **Integridade de Chave:** `neo_id IS NOT NULL` e `data_aproximacao IS NOT NULL` — **0 violações** (Q1 e Q2).
  2. **Plausibilidade Física:** `diametro_max_km > 0` e `velocidade_relativa_km_s > 0` — **0 violações** (Q1 e Q2).
  3. **Plausibilidade Orbital:** `distancia_minima_km > 0` — **0 violações** (Q1 e Q2).
  - *Ação tomada:* Registros que violarem qualquer uma das 3 regras são descartados antes do `MERGE` e contabilizados no log de auditoria.

---

## 4. Principais Insights e Reconciliação entre Camadas

### Conferência de Volumetria (100% de retenção)

| Camada / Tabela | Fatia Q1 | Fatia Q2 | Total Consolidado | Status |
| :--- | :---: | :---: | :---: | :--- |
| **Landing** ([`bronze_ingestao.ipynb`](notebooks/bronze_ingestao.ipynb) — JSONs vs. `element_count`) | 13 arq. (413) | 13 arq. (409) | **26 arquivos (822)** | Conferido |
| **Bronze** ([`bronze_ingestao.ipynb`](notebooks/bronze_ingestao.ipynb) — `neows_q1_raw` + `neows_q2_raw`) | 13 linhas (413) | 13 linhas (409) | **26 linhas (822 eventos)** | Conferido |
| **Silver** ([`03_silver.ipynb`](notebooks/03_silver.ipynb) — `asteroides.silver.aproximacoes`) | 413 | 409 | **822 registros únicos** | [2º MERGE = 0 linhas](docs/images/silver_merge_0_linhas.png) |
| **Gold** ([`04_gold.ipynb`](notebooks/04_gold.ipynb) — `resumo_mensal_risco`) | 413 | 409 | **822 aproximações** | [Conferido (822 = 822)](docs/images/gold_reconciliacao_822.png) |
| **Gold** ([`04_gold.ipynb`](notebooks/04_gold.ipynb) — `ranking_asteroides_perigosos`) | 413 | 409 | **822 asteroides** | [Conferido (822 = 822)](docs/images/gold_reconciliacao_822.png) |


### Destaques Analíticos (1º Semestre de 2025)
- **Volume e Periculosidade:** Foram registradas **822 aproximações** entre janeiro e junho de 2025 (pico em janeiro com **147** eventos), das quais **89 (10,8%)** são classificadas pela NASA como potencialmente perigosas.
- **Top 3 Asteroides em Nível Crítico (`potencialmente_perigoso = true` e distância $\le 10$ distâncias lunares):**
  1. `424482 (2008 DG5)` (`neo_id: 2424482`)
  2. `535844 (2015 BY310)` (`neo_id: 2535844`)
  3. `(2020 BC6)` (`neo_id: 3989144`)

---

## 5. Evidências de Execução (Job DAB, Idempotência e Reconciliação)

### Orquestração via Databricks Asset Bundle (`5/5 Succeeded`)
![Execução do Job pipeline_asteroides](docs/images/job_5_tasks_verdes.png)

### Idempotência do `MERGE` na Silver (`0 linhas mexidas` + `DESCRIBE HISTORY`)
![MERGE idempotente na Silver](docs/images/silver_merge_0_linhas.png)

### Reconciliação de Volumetria Silver vs. Gold (`822 = 822 = 822`)
![Conferência de soma na Gold](docs/images/gold_reconciliacao_822.png)

---

## 6. Limitações Conhecidas

- **Recorte Temporal:** O pipeline processa o primeiro semestre de 2025 (`Q1` e `Q2`), podendo ser expandido para `Q3` e `Q4` apenas adicionando as respectivas tasks no `databricks.yml`.
- **Natureza Orbital:** Os valores de distância mínima e velocidade relativa refletem as efemérides calculadas pelo JPL/NASA na data da extração.

---

## 7. Como Reproduzir

```bash
# 1. Configurar credencial da NASA no Databricks Secrets
databricks secrets create-scope nasa -p lakehouse
databricks secrets put-secret nasa api_key --string-value "SUA_CHAVE_NASA" -p lakehouse

# 2. Validar segurança e estrutura do repositório
python scripts/validate_repo.py

# 3. Validar e implantar o bundle no Databricks
databricks bundle validate -p lakehouse
databricks bundle deploy -p lakehouse

# 4. Executar o pipeline (reaproveitando arquivos da landing)
databricks bundle run pipeline_asteroides -p lakehouse

# 5. Executar forçando nova coleta da API da NASA
databricks bundle run pipeline_asteroides -p lakehouse --params ano=2025,extrair=sim
```

---

## Estrutura do Repositório

```text
lakehouse-asteroides/
├── databricks.yml                  # Definição IaC do Job DAB (5 tasks, parâmetros e depends_on)
├── notebooks/
│   ├── 00_teste_api.ipynb          # Validação inicial de rede e Databricks Secrets
│   ├── bronze_ingestao.ipynb       # Extração com retry/backoff + Auto Loader parametrizado
│   ├── 03_silver.ipynb             # Contrato tipado, 3 regras de DQ e MERGE com versão
│   └── 04_gold.ipynb               # Tabelas analíticas Gold, COMMENT e reconciliação
├── scripts/
│   └── validate_repo.py            # Auditoria estática de estrutura e segurança (zero segredos)
├── docs/
│   └── images/                     # Capturas de tela das validações (Job, MERGE e Gold)
├── .gitignore
├── LICENSE
└── README.md
```


---

## Fontes e Atribuição

- **NASA NeoWs (Near Earth Object Web Service) API:** https://api.nasa.gov/
- **Atribuição de Dados:** Dados públicos fornecidos pelo *Center for Near-Earth Object Studies* (CNEOS / NASA Jet Propulsion Laboratory).

---

## Autor

[Robert Rossi](https://github.com/robertrossi)