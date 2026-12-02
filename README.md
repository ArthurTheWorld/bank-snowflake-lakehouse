# 🏦 Bank Lakehouse no Snowflake

[![CI](https://github.com/ArthurTheWorld/bank-snowflake-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/ArthurTheWorld/bank-snowflake-lakehouse/actions/workflows/ci.yml)
![Snowflake](https://img.shields.io/badge/Snowflake-Snowpipe-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Silver%20%2F%20Gold-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.x-017CEE?logo=apacheairflow&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-AWS-844FBA?logo=terraform&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)

Pipeline de dados **quase em tempo real** sobre um banco **real e anonimizado** (dataset
**Berka**: 1.056.320 transações, 4.500 contas, 5.369 clientes, 682 empréstimos, 1993–1998).

Arquivos chegam ao S3, o **Snowpipe** carrega sozinho no Bronze, o **dbt** transforma em
Silver e Gold, o **Airflow** garante que a ingestão está saudável antes de cada
transformação e um **dashboard Streamlit** consome o Gold como o papel de menor privilégio,
**verificando que o mascaramento de dados pessoais (LGPD) está de fato ativo**.

> **Por que um banco?** Dado financeiro vem com dado pessoal de verdade. No Berka, o campo
> `birth_number` do cliente codifica **data de nascimento e sexo ao mesmo tempo**. Isso torna
> governança, mascaramento e minimização de dados parte central do projeto, não um enfeite.

---

## Sumário

- [Arquitetura](#arquitetura)
- [O que o projeto demonstra](#o-que-o-projeto-demonstra)
- [Dataset e suas peculiaridades reais](#dataset-e-suas-peculiaridades-reais)
- [Modelo de dados](#modelo-de-dados)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Como executar](#como-executar)
  - [Nível 1 — sem nenhuma conta (testes, replay, dashboard demo)](#nível-1--sem-nenhuma-conta)
  - [Nível 2 — deploy completo (Snowflake + AWS)](#nível-2--deploy-completo-snowflake--aws)
- [Dashboard](#dashboard)
- [Decisões de arquitetura](#decisões-de-arquitetura)
- [Testes e validação](#testes-e-validação)
- [CI](#ci)
- [Custo e desmontagem](#custo-e-desmontagem)
- [Limitações e próximos passos](#limitações-e-próximos-passos)
- [Créditos](#créditos)

---

## Arquitetura

```mermaid
flowchart LR
    A["replay_events.py<br/>cadastros 1x + transações<br/>em micro-batches cronológicos"] --> B[("S3<br/>bank/tabela/*.csv.gz")]
    B -->|"evento S3 → SQS"| C["Snowpipe<br/>8 pipes serverless"]
    C --> D["BRONZE<br/>tudo VARCHAR + metadados de carga"]
    D -->|"dbt staging<br/>incremental · dedupe · decodificação"| E["SILVER<br/>tipado e deduplicado"]
    E -->|"dbt marts"| F["GOLD<br/>dimensões · fatos · agregados"]
    F --> G["Dashboard Streamlit<br/>papel BANK_REPORTER"]
    H["Airflow · a cada 15 min<br/>check_snowpipes → source freshness → dbt build"] -.-> D
```

| Camada | Conteúdo | Quem escreve |
|---|---|---|
| **BRONZE** | Dado cru, **tudo `VARCHAR`**, mais `_file_name`, `_file_row_number`, `_loaded_at` | Snowpipe (`BANK_LOADER`) |
| **SILVER** | Tipado, deduplicado, códigos tchecos traduzidos, `birth_number` decodificado e descartado | dbt (`BANK_TRANSFORMER`) |
| **GOLD** | Dimensões, fatos e agregados prontos para consumo; colunas pessoais mascaradas | dbt (`BANK_TRANSFORMER`) |
| **GOVERNANCE** | Masking policies | scripts SQL (`SYSADMIN`) |

## O que o projeto demonstra

| Recurso | Onde |
|---|---|
| Snowpipe `AUTO_INGEST` (S3 → SQS) com storage integration | [`infra/snowflake/02_ingestion.sql`](infra/snowflake/02_ingestion.sql), [`infra/aws/`](infra/aws) |
| Roles com menor privilégio (loader / transformer / reporter) | [`infra/snowflake/01_account_setup.sql`](infra/snowflake/01_account_setup.sql) |
| Resource monitor + warehouses XS com auto-suspend | [`infra/snowflake/01_account_setup.sql`](infra/snowflake/01_account_setup.sql) |
| **Masking policies (LGPD)** aplicadas via dbt | [`infra/snowflake/03_governance.sql`](infra/snowflake/03_governance.sql), [`dbt_project/macros/apply_masking.sql`](dbt_project/macros/apply_masking.sql) |
| Modelos **incrementais** com janela de segurança contra chegada fora de ordem | [`dbt_project/macros/incremental_filter.sql`](dbt_project/macros/incremental_filter.sql) |
| Clustering key em tabela de fatos incremental | [`fct_transactions.sql`](dbt_project/models/marts/fct_transactions.sql) |
| Clone **zero-copy** para CI do dbt, com trava de segurança | [`ci/snowflake_clone.py`](ci/snowflake_clone.py), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |
| Monitoramento de saúde dos Snowpipes na orquestração | [`orchestration/dags/bank_pipe_health.py`](orchestration/dags/bank_pipe_health.py) |
| Dashboard que **recusa papel privilegiado** e **verifica o mascaramento nos dados** | [`dashboard/`](dashboard) |
| IaC na AWS (bucket, role de menor privilégio, notificação S3 → SQS) | [`infra/aws/`](infra/aws) |

## Dataset e suas peculiaridades reais

O **Berka** (PKDD'99 Discovery Challenge) é um banco tcheco real e anonimizado:

| Tabela | Linhas | Papel |
|---|---:|---|
| `trans` | 1.056.320 | Transações (**o fluxo de eventos**) |
| `account` | 4.500 | Contas |
| `client` | 5.369 | Clientes (com `birth_number`) |
| `disp` | 5.369 | Liga cliente a conta (titular / autorizado) |
| `card` | 892 | Cartões |
| `loan` | 682 | Empréstimos |
| `order` | 6.471 | Ordens permanentes |
| `district` | 77 | Distritos (dados socioeconômicos) |

Peculiaridades **medidas nos dados originais** (não suposições) e como o pipeline lida com elas:

- **`type` traz o valor `VYBER`** (16.666 linhas) que a documentação oficial não cita (ela lista só
  `PRIJEM` e `VYDAJ`). Tratado como débito (saque) e coberto por `accepted_values`.
- **"Sem informação" aparece de duas formas**: `''` (481.881 linhas em `k_symbol`) e `' '`, um
  espaço (53.433 linhas). O Snowpipe grava o vazio como `NULL` e o espaço como espaço;
  `nullif(trim(...), '')` no Silver trata os dois.
- **`operation` é vazio em todas as 183.114 linhas de juros creditados.**
- **`'?'` no lugar de números** em um distrito: `try_to_*` devolve `NULL` em vez de falhar.
- **A ordem das transações dentro do mesmo dia é ambígua.** O `trans_id` não é cronológico:
  ordenar por `(data, trans_id)` reproduz o saldo em apenas ~50% das linhas (~80% com desempate
  decrescente). Por isso **não existe** teste de "saldo linha a linha".
- **O ledger não fecha em ~1,4% das contas** (64 de 4.500; divergência de até ~2,7).

> Os dados **não estão** no repositório (`.gitignore`). Veja [Créditos](#créditos).

## Modelo de dados

**Silver** (`dbt_project/models/staging/`): `stg_transaction` (incremental), `stg_account`,
`stg_client`, `stg_disposition`, `stg_card`, `stg_loan`, `stg_standing_order`, `stg_district`.

**Gold** (`dbt_project/models/marts/`):

| Modelo | Grão | Destaque |
|---|---|---|
| `fct_transactions` | uma transação | Incremental (`merge`), `cluster_by` data; `partner_account` **mascarada** |
| `fct_loans` | um empréstimo | `repaid_ratio` = pago ÷ devido (parcela × prazo) |
| `dim_accounts` | uma conta | Região, frequência de extrato, titular |
| `dim_clients` | um cliente | Sexo e `age_band`; `birth_date` **mascarada** |
| `dim_districts` | um distrito | Indicadores socioeconômicos, crimes por mil habitantes |
| `dim_cards` | um cartão | Tipo, emissão, conta e cliente |
| `agg_daily_flows` | um dia | Créditos, débitos, fluxo líquido (para BI) |
| `agg_account_monthly` | conta × mês | Fluxo e saldo de fechamento |
| `agg_loan_portfolio` | região × situação | Carteira de crédito |

## Estrutura do repositório

```text
.
├── infra/
│   ├── snowflake/          # 01 roles/warehouses/monitor · 02 ingestão/pipes · 03 masking policies
│   └── aws/                # Terraform: bucket, role de leitura, notificação S3 → SQS
├── ingestion/
│   └── replay_events.py    # reproduz o Berka como fluxo: cadastros 1x + transações em micro-batches
├── dbt_project/
│   ├── models/staging/     # Silver
│   ├── models/marts/       # Gold
│   ├── macros/             # incremental com lookback · masking · nomes de schema
│   └── tests/              # teste singular (ledger) com severidade warn
├── orchestration/dags/     # DAG do Airflow + verificação de saúde dos Snowpipes
├── dashboard/              # Streamlit (backend Snowflake e backend demo DuckDB)
├── ml/                     # modelo de risco de calote (núcleo, Snowpark, treino local)
├── ci/                     # clone zero-copy do banco para o CI do dbt
├── tests/                  # pytest + harness de validação dos modelos em DuckDB
├── requirements.txt        # pipeline (dbt-snowflake, pandas, boto3)
├── requirements-dev.txt    # testes (pytest, sqlfluff, streamlit, duckdb...)
├── requirements-demo.txt   # gerar o banco demo e rodar o harness (dbt-duckdb)
└── .github/workflows/      # CI
```

## Como executar

Há quatro conjuntos de dependências, em ambientes virtuais **separados**: `streamlit` e
`dbt-core` exigem versões incompatíveis de `protobuf`.

| Arquivo | Para quê |
|---|---|
| `requirements-dev.txt` | Rodar a suíte de testes |
| `requirements-demo.txt` | Gerar o banco demo do dashboard e rodar o harness de validação (executam dbt em DuckDB) |
| `dashboard/requirements.txt` | Rodar o dashboard |
| `requirements.txt` | Operar o pipeline de verdade (dbt contra o Snowflake) |

Os 8 arquivos `.asc` do Berka (`account`, `card`, `client`, `disp`, `district`, `loan`,
`order`, `trans`) devem estar em `data/raw/`.

### Nível 1 — sem nenhuma conta

Não precisa de Snowflake nem de AWS.

```bash
git clone https://github.com/ArthurTheWorld/bank-snowflake-lakehouse.git
cd bank-snowflake-lakehouse

# 1) Testes
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest                      # 148 testes (a suíte não precisa dos dados)

# 2) Replay local: gera os arquivos que iriam para o S3 (29 arquivos: 7 cadastros + 22 lotes)
python ingestion/replay_events.py --source-dir data/raw --target local --local-dir out

# 3) Dashboard em modo demo (dois ambientes, por causa do protobuf)
python -m venv .venv-demo && source .venv-demo/bin/activate
pip install -r requirements-demo.txt
python dashboard/build_demo_db.py --source-dir data/raw       # gera demo/bank_demo.duckdb (~35 MB)
deactivate

python -m venv .venv-dash && source .venv-dash/bin/activate
pip install -r dashboard/requirements.txt
DASHBOARD_BACKEND=duckdb streamlit run dashboard/app.py

# 4) (opcional) Validar a lógica dos modelos com 1 milhão de transações reais
source .venv-demo/bin/activate
python ingestion/replay_events.py --source-dir data/raw --target local --local-dir /tmp/bank_out
python tests/validate_models_duckdb.py --replay-dir /tmp/bank_out --source-dir data/raw
python tests/validate_models_duckdb.py --replay-dir /tmp/bank_out --source-dir data/raw --negative-control
```

### Nível 2 — deploy completo (Snowflake + AWS)

**Pré-requisitos:** conta Snowflake (o trial de 30 dias serve) na **edição Enterprise**
(masking policy não existe na Standard), hospedada na **AWS**, na mesma região do bucket; conta
AWS com permissão para criar S3/IAM; Terraform ≥ 1.5.

Há uma dependência circular entre Snowflake e AWS (a *storage integration* precisa do ARN da
role; a role precisa do principal que só a integration revela), por isso a aplicação é feita
em **fases**:

```bash
# Fase 1 — AWS: bucket + role (confiando só na própria conta por enquanto)
cd infra/aws
terraform init
terraform apply -var bucket_name=<seu-bucket-unico>
#   anote o output snowflake_role_arn

# Snowflake: rode 01_account_setup.sql (ACCOUNTADMIN).
# Em 02_ingestion.sql troque <AWS_ROLE_ARN> e <BUCKET_NAME> e rode.
#   DESC INTEGRATION BANK_S3_INT  ->  anote
#     STORAGE_AWS_IAM_USER_ARN  e  STORAGE_AWS_EXTERNAL_ID

# Fase 2 — AWS: fecha a relação de confiança com o Snowflake
terraform apply -var bucket_name=<bucket> \
  -var snowflake_iam_user_arn=<STORAGE_AWS_IAM_USER_ARN> \
  -var snowflake_external_id=<STORAGE_AWS_EXTERNAL_ID>

# Fase 3 — AWS: liga a notificação S3 -> SQS do Snowpipe
#   SHOW PIPES IN SCHEMA BANK_LAKEHOUSE.BRONZE  ->  coluna notification_channel
terraform apply -var bucket_name=<bucket> \
  -var snowflake_iam_user_arn=<...> -var snowflake_external_id=<...> \
  -var snowpipe_sqs_arn=<notification_channel>

# Snowflake: rode 03_governance.sql
```

Depois, com o ambiente de `requirements.txt` ativo:

```bash
# 1) Ingestão: cadastros + transações em 22 lotes, um a cada 30 s
python ingestion/replay_events.py --source-dir data/raw \
    --target s3 --bucket <bucket> --batch-size 50000 --interval-seconds 30

# 2) Acompanhe o Snowpipe no Snowflake
#    SELECT SYSTEM$PIPE_STATUS('BANK_LAKEHOUSE.BRONZE.PIPE_TRANSACTIONS');
#    SELECT * FROM TABLE(BANK_LAKEHOUSE.INFORMATION_SCHEMA.COPY_HISTORY(
#        TABLE_NAME => 'TRANSACTIONS', START_TIME => DATEADD(hour, -1, CURRENT_TIMESTAMP())));

# 3) dbt
export SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PASSWORD=...
cd dbt_project
DBT_PROFILES_DIR=. dbt source freshness
DBT_PROFILES_DIR=. dbt build
```

Para repetir o replay no mesmo prefixo use `--run-id <algo>`: o Snowpipe não recarrega um nome de
arquivo já visto nos últimos 14 dias. A DAG do Airflow está em
[`orchestration/dags/`](orchestration/dags) (variáveis `SNOWFLAKE_*`, `DBT_PROJECT_DIR`, `DBT_TARGET`).

## Machine learning: risco de calote de empréstimo

Pergunta: **dá para estimar, no dia da concessão, quais empréstimos terminarão mal?**
No Berka são 682 empréstimos e cerca de 11% "maus" (status B ou D), um problema **pequeno**.
Por isso o projeto investe em desenho e avaliação honestos, não em prometer acurácia.

| Peça | Onde |
|---|---|
| Features **point-in-time** (só transações *anteriores* à concessão) | [`ml_loan_features`](dbt_project/models/marts/ml_loan_features.sql), modelo dbt do Gold |
| Núcleo do modelo: baselines, validação cruzada, bootstrap, split temporal | [`ml/risk_model.py`](ml/risk_model.py) |
| Treino no Snowflake via Snowpark; grava `ML.MODEL_RUNS` e `ML.LOAN_RISK_SCORES` | [`ml/snowpark_job.py`](ml/snowpark_job.py), [`04_ml.sql`](infra/snowflake/04_ml.sql) |
| Treino local, sem conta Snowflake, lendo o banco do dashboard | [`ml/train_local.py`](ml/train_local.py) |

Decisões que o projeto toma de propósito:

- **Sem vazamento.** `repaid_ratio`, status e pagamentos feitos não entram: são consequência do
  desfecho. Um teste altera todas as transações posteriores à concessão e exige que nenhuma
  feature mude; outro barra as colunas proibidas.
- **O baseline que importa** é uma regressão logística só com as condições do contrato (valor,
  prazo, parcela). O modelo com histórico da conta só "agrega sinal" se o intervalo de 95% da
  *diferença* de AUC ficar acima de zero. Se não ficar, o relatório diz isso.
- **Predições fora da amostra.** A tabela de risco guarda o score de validação cruzada
  (`SCORE_KIND = out_of_fold`), nunca a predição de um modelo sobre linhas em que ele treinou.
- **Controles.** Com sinal plantado em dados sintéticos o pipeline o encontra (controle positivo);
  com rótulo aleatório ou embaralhado ele **não** inventa sinal (controle negativo).
- **Histórico de execuções** em `ML.MODEL_RUNS`: dá para ver se o modelo piorou após novas cargas.

```bash
python dashboard/build_demo_db.py --source-dir <pasta .asc>       # gera demo/bank_demo.duckdb (com ml_loan_features)
python ml/train_local.py --duckdb demo/bank_demo.duckdb --out docs/ML_REPORT.md
# no Snowflake (após dbt build e 04_ml.sql):
pip install -r requirements-ml.txt && python ml/snowpark_job.py
```

> **Os números do Berka real ainda não foram gerados.** Os testes usam dados sintéticos com sinal
> plantado só para provar a mecânica; eles **não** estimam o desempenho real. Rode
> `train_local.py` e cole o resultado em `docs/ML_REPORT.md`. Limites já conhecidos: poucos maus, o
> rótulo C (em andamento) é tratado como bom e pode virar mau depois.

## Dashboard

Lê **só o Gold**, como `BANK_REPORTER`, e torna o mascaramento *visível e verificável*:

- **Recusa-se a rodar com papel privilegiado** (`BANK_TRANSFORMER`, `SYSADMIN`, `ACCOUNTADMIN`…).
  Um dashboard de consumo com acesso a dado sem máscara anula a policy.
- **Verifica os dados, não o papel declarado.** A aba *Privacidade* checa se todas as
  `birth_date` caem em 1º de janeiro e se todo `partner_account` é SHA-256. Se o papel é o certo
  mas a policy estiver ausente ou quebrada, o app acusa *"vendo dados SEM máscara"*.
- **Mostra o que a máscara preserva:** faixa etária, ano de nascimento e contrapartes frequentes
  (mesma conta externa = mesmo hash) continuam analisáveis.
- Consulta só marts pequenos (`agg_*`) ou a tabela de fatos com `LIMIT`/agregação, com cache de
  5 min: no Snowflake, cada consulta é custo de warehouse.
- Abas: **Visão geral · Contas · Crédito · Privacidade (LGPD)**.

```bash
# Contra o Snowflake de verdade (usuário com o papel BANK_REPORTER)
export SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PASSWORD=...   # SNOWFLAKE_ROLE=BANK_REPORTER é o padrão
streamlit run dashboard/app.py
```

**Modo demo = emulação.** No DuckDB, o schema `GOLD` tem *views* que aplicam a mesma lógica das
duas policies (`DATE_TRUNC('YEAR')` e SHA-256) sobre o `GOLD_RAW`, que faz o papel da "visão
privilegiada". O mascaramento de verdade acontece no Snowflake, por papel.

**Comparação lado a lado (somente demonstração).** No demo ela aparece sozinha. No Snowflake,
defina `DASHBOARD_COMPARE_ROLE=BANK_TRANSFORMER` e dê os dois papéis ao usuário; o app troca de
papel apenas para essa consulta e **sempre volta a `BANK_REPORTER`**, mesmo se a consulta falhar
(coberto por teste). Em produção, não habilite isso.

## Decisões de arquitetura

**Cadastros uma vez, transações em fluxo.** Em um banco, contas e clientes mudam devagar e as
transações chegam o tempo todo. O replay envia os 7 cadastros no início e depois as transações
em lotes de 50.000, em ordem de data. Os arquivos originais (`;`, CRLF, aspas) são normalizados
para CSV, mas **nenhum valor é alterado**: `?`, ` ` e vazios chegam como na fonte.

**Bronze 100% `VARCHAR`, com metadados de carga.** O Bronze nunca rejeita linha por tipo.
Tipagem e limpeza são do Silver (`try_to_*` devolve `NULL` em vez de falhar). Se um arquivo vier
com lixo, o problema fica visível e rastreável até a linha de origem. As colunas do distrito
(`A1`…`A16` no original) ganham nomes legíveis no DDL.

**Incremental com janela de segurança.** Pipes e arquivos diferentes confirmam suas transações
fora de ordem: uma linha com `_loaded_at` *menor* que o máximo já processado ainda pode aparecer
depois da última execução do dbt. Um filtro `> max(_loaded_at)` perderia essas linhas **em
silêncio**. Reprocessar a última hora é seguro porque `stg_transaction` e `fct_transactions`
usam `merge` por `trans_id`. Isto foi **provado**: sem a janela, um lote que chega fora de ordem
perde 50.000 transações sem nenhum erro (ver [Testes e validação](#testes-e-validação)).

**`birth_number` é decodificado e descartado no Silver.** `stg_client` extrai `sex` e
`birth_date` e **não propaga** o valor cru (minimização de dados). No Gold, `birth_date` sai
generalizada para 1º de janeiro do ano para quem não é `BANK_TRANSFORMER`; `age_band` (calculada
antes do mascaramento) preserva análises por faixa etária.

**`partner_account` em hash.** O número da conta da contraparte sai em SHA-256 estável: "quantos
pagamentos para a mesma conta externa" continua respondível sem expor o número. A policy é
aplicada por *post-hook* com `FORCE`, porque o dbt recria tabelas e uma associação feita uma
única vez se perderia.

**Teste de ledger independente de ordem.** Em vez de comparar saldos linha a linha (a ordem
intra-dia é ambígua), `assert_ledger_reconciles_with_balance` exige que o total movimentado da
conta bata, com tolerância de 1,00, com *algum* saldo registrado no último dia dela. Fica como
`warn`: o defeito da fonte aparece em toda execução sem derrubar o pipeline.

**Validação de negócio do modelo de crédito.** `fct_loans.repaid_ratio` separa os grupos como
deveria nos dados reais: finalizados e pagos (A) = **1,00**; finalizados e não pagos (B) = 0,77;
em curso (C/D) ≈ 0,45.

**dbt para Silver/Gold (e não Dynamic Tables).** Dynamic Tables seriam a escolha nativa do
Snowflake; o dbt foi mantido por trazer testes, documentação, linhagem e CI. Trocar é um próximo passo.

**Limitação consciente.** `agg_account_monthly` e `agg_daily_flows` são reconstruídas por inteiro
a cada execução (1 milhão de linhas é barato; em volume real seriam incrementais por mês). E os
arquivos do replay têm ~3 MB comprimidos, bem abaixo dos 100–250 MB que o Snowflake recomenda
para o Snowpipe: aceitável para demonstração.

## Testes e validação

```bash
python -m pytest                                    # 148 testes (requirements-dev.txt)
python tests/validate_models_duckdb.py --replay-dir <saida do replay> --source-dir data/raw
python tests/validate_models_duckdb.py ... --negative-control   # prova que o teste pega o bug
```

### ✅ Validado

| O quê | Como |
|---|---|
| **148 testes `pytest`** em ambiente limpo | Replay (nenhuma transação perdida ou duplicada, ordenação numérica do `trans_id`, `' '`/`?`/vazio preservados), parsing dos 3 scripts SQL, **contrato DDL ↔ pipes ↔ replay** (as posições `$1…$n` de cada pipe batem com as colunas da tabela), saúde dos pipes, trava do CI e o **dashboard** (lógica de verificação, consultas, troca de papel e interface via Streamlit `AppTest` em 4 cenários) |
| **Replay idêntico à fonte** | As 8 tabelas lidas de volta são iguais, linha a linha, aos `.asc` originais (1.056.320 transações em 22 lotes cronológicos) |
| **Lógica dos 84 nós do dbt** com 1 milhão de transações reais, em DuckDB | 83 passam e 1 é `warn` (o ledger). Resultado **incremental idêntico ao full-refresh**, passando por carga inicial, novos lotes, **um lote que chega fora de ordem** e **reentrega de um lote**; totais batendo com a fonte; `birth_number` decodificado pelo dbt **igual a uma reimplementação independente em pandas** para os 5.369 clientes |
| **Controle negativo** | Com `incremental_lookback_hours=0`, o harness detecta a perda silenciosa de 50.000 transações (1.006.320 vs 1.056.320) |
| **ML (mecânica)** | `ml_loan_features` executado em DuckDB com dados sintéticos e conferido contra um cálculo independente em pandas; teste de **não vazamento do futuro**; controles positivo e negativo; avaliação fora da amostra; `dbt parse` sem warnings. **Não** mede desempenho no Berka real |
| `dbt parse` e DAG | `dbt parse` sem warnings; DAG carregada num `DagBag` real do Airflow 3.3 |
| Dashboard | Servidor Streamlit sobe e responde; interface testada com os **tipos que o conector do Snowflake devolve** (`Decimal`, `date`), o que revelou e corrigiu um `TypeError` real |

### ⚠️ Ainda não validado em conta real

O desenvolvimento aconteceu sem acesso a uma conta Snowflake nem AWS. Valide na sua:

- Execução real dos scripts `infra/snowflake/*.sql` (só a **sintaxe** foi checada) e das funções
  específicas do Snowflake (`TRY_TO_DATE` com formato, `QUALIFY`, `MERGE`). No harness DuckDB os
  formatos `'YYYYMMDD'` e `'YYYYMMDD HH24:MI:SS'` são **ignorados** pelas macros de
  compatibilidade: a lógica foi provada, a sintaxe Snowflake desses formatos não.
- Aplicação e comportamento por papel das **masking policies**.
- `terraform validate` / `apply` (só a sintaxe HCL foi checada; o CI roda `fmt -check` e `validate`).
- O job `dbt-build-on-clone` do CI e o comportamento de pipes em clones (o script pausa os pipes
  do clone por precaução).
- O **dashboard contra o Snowflake real** (conexão, `USE ROLE` da comparação, policies por papel).
- **Todo o ML**: `snowpark_job.py` e `04_ml.sql` nunca rodaram numa conta Snowflake (o teste usa uma
  sessão falsa), e o desempenho no Berka real ainda não foi medido.
- O harness troca `merge` por `delete+insert`, `dateadd` por aritmética de intervalo e a masking
  policy por no-op: prova a lógica, não a sintaxe Snowflake.

## CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) tem quatro jobs:

| Job | O que faz |
|---|---|
| `python-tests` | `pytest` (148 testes) |
| `dbt-parse` | `dbt parse` com credenciais fictícias (valida a estrutura sem conexão) |
| `terraform` | `fmt -check`, `init -backend=false` e `validate` em `infra/aws` |
| `dbt-build-on-clone` | Fora de pull requests (push em `main` ou execução manual) **e só se os secrets do Snowflake existirem**: cria um clone zero-copy do banco, roda `dbt build --target ci` nele e **sempre** derruba o clone no fim |

O script de clone só aceita nomes que começam com `BANK_LAKEHOUSE_CI_`: um erro de variável não
consegue clonar por cima nem derrubar o `BANK_LAKEHOUSE` real (coberto por teste).

## Custo e desmontagem

Warehouses `XSMALL` com auto-suspend de 60 s e um resource monitor de 10 créditos por mês (avisa
em 80%, suspende em 100%). O Snowpipe é serverless e cobra por arquivo processado.

```sql
-- Snowflake
DROP DATABASE IF EXISTS BANK_LAKEHOUSE;
DROP WAREHOUSE IF EXISTS TRANSFORM_WH;
DROP WAREHOUSE IF EXISTS REPORTING_WH;
DROP RESOURCE MONITOR IF EXISTS BANK_MONITOR;
DROP INTEGRATION IF EXISTS BANK_S3_INT;
```

```bash
terraform destroy -var bucket_name=<bucket>     # o bucket tem force_destroy (lake de demonstração)
```

## Limitações e próximos passos

- Agendar o retreino com uma Task do Snowflake e um stored procedure Snowpark (hoje é manual).
- Não há **contrato de dados** validando o schema do arquivo *antes* da ingestão.
- Os objetos do Snowflake são criados por scripts SQL, não por Terraform; migrar para o provider
  `Snowflake-Labs/snowflake` é um próximo passo.
- Tornar `agg_account_monthly` incremental por mês e comparar com **Dynamic Tables**.
- O usuário do dbt e do dashboard usam senha; em produção, autenticação por **chave**.
- Adicionar capturas de tela do dashboard.

## Créditos

- **Dataset:** Berka, *PKDD'99 Discovery Challenge* (dados financeiros anonimizados de um banco
  tcheco). Página oficial:
  <https://sorry.vse.cz/~berka/challenge/pkdd1999/berka.htm>. Confira os termos de uso antes de
  redistribuir; **os dados não fazem parte deste repositório**.
- **Autor:** Luiz Arthur Rufino Rodrigues · [@ArthurTheWorld](https://github.com/ArthurTheWorld)
