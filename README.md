# Extrator e Pipeline ETL do SISAB (Produção em Saúde)

Coletor automatizado em Python + Playwright com **arquitetura modular por estratégia de extração** e pipeline ETL (`E1`–`E6`, em **Parquet** como formato principal e carga via `COPY` no PostgreSQL) para extração, padronização, agregação, validação, relato e carga da série histórica de atendimentos individuais por município no portal **SISAB (Sistema de Informação em Saúde para a Atenção Básica)**, do Ministério da Saúde, alinhado à arquitetura do projeto **Rede SOFIA (`pipeline_sofia/sisab/`)**.

---

## 1. Contexto e Motivação

O portal do SISAB disponibiliza dados públicos e agregados de produção da Atenção Primária à Saúde (`RelSauProducao.xhtml`). Apesar de ricos para análises epidemiológicas, extrair e tratar séries históricas longas manualmente pela interface web traz gargalos operacionais recorrentes:

- **Volume repetitivo:** uma janela de abril/2013 a outubro/2026 soma **163 competências mensais por módulo**. Para 6 módulos por CID + 1 módulo de Condição Avaliada, são mais de **1.100 consultas individuais**.
- **Nome de arquivo sempre igual:** toda exportação do portal baixa o arquivo com o mesmo nome genérico (`RelatorioSaudeProducao.csv`), exigindo renomeação imediata para evitar sobrescrita e perda de rastreabilidade.
- **Limites técnicos da aplicação JSF/JBoss:** a página do relatório possui ~6 MB de HTML (carregando municípios e tabelas CID/CIAP no DOM) e impõe um limite interno de servidor (`maxParameterCount = 512`). Consultar filtrando múltiplos municípios por UF estoura esse limite em estados grandes; aqui o coletor contorna o problema usando **`Unidade Geográfica = Brasil`** com **`Linha = Município`** e a **`Coluna`** definida pela estratégia do módulo (`CID` ou `Probl/ Condição Avaliada`).
- **Filtros secundários abertos:** os filtros opcionais da tela (`Tipo de Equipe`, `Categoria do Profissional`, `Sexo`, `Local de Atendimento` e `Tipo de Atendimento`) permanecem sem marcação (`Nada selecionado`), e `Faixa Etária` permanece em `Ignorar`.
- **Meses sem registros silenciosos:** quando uma competência não tem casos registrados, o SISAB não baixa um CSV vazio — ele retorna **HTTP `204` (`No Content`)** e recarrega o formulário sem disparar download.
- **Cabeçalhos, totais e rodapés nos CSVs brutos:** cada exportação inclui blocos de título/filtros no topo, `;` excedente ao final das linhas e rodapés oficiais (`Fonte:` e `Dado gerado em:`), que são removidos exclusivamente por script para preservar a camada bruta intocada.

### Automação controlada ("até certo ponto")

O objetivo deste projeto não é fazer *scraping* agressivo nem sobrecarregar a infraestrutura do Ministério da Saúde, mas substituir o clique manual repetitivo por um fluxo **sequencial, auditável e retomável**:

- **1 único worker sequencial** reaproveitando a sessão do navegador, com pausas aleatórias (*jitter* de `2,5s` a `5,0s`) entre consultas para manter um ritmo próximo ao humano.
- **Resiliência de rede:** renovação preventiva de sessão JSF (a cada 40 consultas), *backoff* exponencial (`15s` → `45s` → `120s`) com novo contexto limpo (`JSESSIONID`) em caso de falha e **disjuntor (*circuit breaker*)** que interrompe a execução após 3 competências seguidas com erro.
- **Camada bronze imutável e rastreável por lote:** cada CSV é auditado antes de ser salvo em `data/bronze/`, preservando cabeçalho de filtros e rodapé oficial sob uma convenção com identificador sequencial de lote por autor (`J<NNNN>`, `L<NNNN>`, ...), alimentando diretamente as etapas `E1` a `E5` do pipeline ETL.

---

## 2. Estrutura do Projeto

```text
sisab_extractor/
├── .gitignore
├── README.md
├── main.py                                  # cli do extrator automatizado (playwright)
├── config/
│   └── catalogos/                           # um json declarativo por frente/tipo de extracao
│       ├── morbidades_cid.json              # 6 modulos por CID (lotes Jxxxx)
│       └── condicoes_avaliadas.json         # modulo Problema/Condicao Avaliada (lotes Lxxxx)
├── src/
│   ├── __init__.py
│   ├── scraper.py                           # motor playwright compartilhado (sessao JSF, 204, retry, backoff)
│   ├── auditor.py                           # auditoria comum de CSVs + delegacao a estrategia do modulo
│   ├── checkpoint.py                        # sqlite WAL com retomada e prefixo de lote configuravel (J, L, ...)
│   └── extratores/                          # estrategias isoladas (1 arquivo por tipo de extracao!)
│       ├── __init__.py                      # registro EXTRATORES e carregador de catalogos
│       ├── base.py                          # contrato ExtratorBase (filtros, sessao e auditoria)
│       ├── cid.py                           # estrategia para modal CIAP/CID
│       └── condicao.py                      # estrategia para Problema/Condicao Avaliada (#condicaoAvaliada)
├── etl/
│   ├── __init__.py
│   ├── comum.py                             # utilitarios compartilhados (leitura streaming Parquet/CSV, slugs, regex)
│   ├── e1_conferir_bronze.py                # E1: arquivo x registro, integridade e sha-256
│   ├── e2_padronizar.py                     # E2: bronze -> silver_sisab_valor.parquet (streaming zstd, Q1..Q3)
│   ├── e3_agregar.py                        # E3: silver -> gold_sisab_municipio_ano.parquet e gold_sisab_uf_ano.parquet
│   ├── e4_validar.py                        # E4: validacoes V1, V2, V4 (ibge), V5 e V6 (opcional)
│   ├── e5_relatar.py                        # E5: manifesto json da execucao e mapa de cobertura
│   ├── e6_carregar.py                       # E6: carga bronze + silver via COPY no PostgreSQL e conferencia gold
│   └── rodar_etl.py                         # orquestrador unico das etapas E1 a E5
├── data/
│   ├── checkpoint.db                        # estado local do coletor (ignorado no git)
│   ├── bronze/                              # csvs brutos validados e imutaveis, separados por tema
│   │   ├── sifg/                            # SISAB_sifg_<AAAAMM>_J0001.csv
│   │   ├── hepa/                            # SISAB_hepa_<AAAAMM>_J0002.csv
│   │   ├── src/                             # SISAB_src_<AAAAMM>_J0003.csv
│   │   ├── tetn/                            # SISAB_tetn_<AAAAMM>_J0004.csv
│   │   ├── toxc/                            # SISAB_toxc_<AAAAMM>_J0005.csv
│   │   ├── sifc/                            # SISAB_sifc_<AAAAMM>_J0006.csv
│   │   └── condicao/                        # SISAB_condicao_<AAAAMM>_L0001.csv (quando extraido)
│   ├── silver/
│   │   ├── silver_sisab_valor.parquet       # tabela longa padronizada (zstd, esquema tipado)
│   │   └── relatorio_e2_silver.json         # resumo e sha-256 da padronizacao E2
│   └── gold/
│       ├── gold_sisab_municipio_ano.parquet # painel anual municipal (um indicador por coluna)
│       ├── gold_sisab_uf_ano.parquet        # painel anual estadual (um indicador por coluna)
│       ├── cobertura_v5_por_tema.csv        # cobertura de competencias, municipios e celulas (V5)
│       ├── mapa_cobertura_uf_ano.csv        # mapa detalhado tema x uf x ano (E5)
│       ├── mapa_cobertura_sisab.md          # resumo visual da cobertura temporal e territorial (E5)
│       ├── relatorio_e3_gold.json           # resumo e hashes da agregacao E3
│       ├── relatorio_e4_validacao.json      # resultado estruturado das validacoes E4
│       └── manifestos/
│           └── manifesto_YYYYMMDD_HHMMSS.json # manifesto padrao pipeline_sofia (E5)
├── registro/
│   ├── registro_bronze.csv                  # registro consolidado por lote (J0001..J0006, L0001..)
│   ├── manifesto_bronze.csv                 # inventario por arquivo com sha-256 e contagem de linhas (E1)
│   └── relatorio_e1_bronze.json             # relatorio de conciliacao da etapa E1
├── referencias/
│   └── municipios_ibge.csv                  # tabela oficial de 5.571 municipios (API Localidades IBGE)
├── docs/
│   └── diagnostico_condicao.png             # captura de tela do formulario SISAB (Condicao Avaliada)
├── analises/
│   └── grafico_morbidade_regiao.py          # graficos de morbidade por regiao (le gold em Parquet)
└── tests/
    ├── conftest.py
    ├── test_e2_padronizar.py                # testes da E2 (CID, Condicao, milhar, erros, Parquet/CSV)
    ├── test_e6_carregar.py                  # testes da E6 (conexao, COPY bronze/silver, idempotencia, gold)
    ├── test_extratores_e_auditor.py         # testes de catalogos, estrategias, auditor e prefixos de lote
    └── test_pipeline_cid_e_condicao.py      # teste de integracao E1..E5 misturando CID + Condicao
```

### Convenção de nomenclatura dos arquivos

- **Camada bronze (extrato mensal individual em `data/bronze/<tema>/`):**
  `SISAB_<tema>_<AAAAMM>_<PREFIXO><NNNN>.csv`
  Exemplos: `SISAB_sifg_201405_J0001.csv` (lote do Jean), `SISAB_condicao_202405_L0001.csv` (lote da Letícia).
- **Convenção longa de coleta manual (também aceita pelo ETL):**
  `SISAB_<relatorio>_<tema>_<nivel>_<recorte>_<ini>_<fim>_<PREFIXO><NNNN>.csv`
- **Identificador de lote (`[A-Z]\d{4}`):** cada autor/catálogo define seu `prefixo_lote` (`J`, `L`, ...) com numeração sequencial independente na tabela `lotes_consulta` do SQLite, evitando colisão de códigos entre integrantes da equipe.

---

## 3. Catálogos e Arquitetura Modular de Extratores (`src/extratores/`)

O motor Playwright (`src/scraper.py`) concentra toda a infraestrutura compartilhada (sessão JSF, detecção de HTTP `204`, seleção flexível ignorando acentos/espaços, retry, backoff, disjuntor e checkpoint). Já o comportamento específico de cada tipo de relatório do SISAB fica isolado em um arquivo próprio dentro de `src/extratores/`.

### Catálogos incluídos em `config/catalogos/`

#### A. Morbidades por CID (`config/catalogos/morbidades_cid.json` — `tipo: "cid"`, prefixo `J`)

| Módulo | Agravo | Códigos mapeados |
| :--- | :--- | :--- |
| `sifg` | Sífilis em Gestante | `CID: O981` |
| `hepa` | Hepatites Virais | `CID: O984` |
| `sifc` | Sífilis Congênita | `CID: A50, A500, A501, A502, A503, A504, A505, A506, A507, A509` |
| `src` | Síndrome da Rubéola Congênita | `CID: P350` |
| `tetn` | Tétano Neonatal | `CID: A33` |
| `toxc` | Toxoplasmose Congênita | `CID: P371` |

> **Atenção (árvore CID no SISAB):** marcar um código pai (como `A50`) **não** marca automaticamente seus filhos (`A500`–`A509`). Todos os subcódigos devem ser listados individualmente.

#### B. Problema/Condição Avaliada (`config/catalogos/condicoes_avaliadas.json` — `tipo: "condicao"`, prefixo `L`)

Contribuição da Letícia para extração das 22 condições avaliadas na Atenção Básica (pré-natal, puerpério, saúde sexual e reprodutiva, rastreamentos, hipertensão, diabetes, puericultura etc.) em um único CSV por competência:

```json
"condicao": {
  "nome": "Problema/Condicao Avaliada - todas as condicoes",
  "tipo": "condicao",
  "coluna": "Probl/ Condição Avaliada",
  "condicoes": [],
  "codigos": []
}
```

- **Sem modal CIAP/CID:** marca as opções diretamente no filtro `#condicaoAvaliada` (o portal retorna HTTP `204` se nenhuma condição for marcada).
- **`"condicoes"`:** lista de códigos `ABP0xx` (ex.: `"ABP001"` = Pré-natal, `"ABP002"` = Puerpério, `"ABP003"` = Saúde sexual e reprodutiva). Lista vazia `[]` marca todas as 22 condições.
- **Auditoria dedicada (`src/extratores/condicao.py`):** exige que **não** haja filtro CID aplicado e valida presença de colunas de condição, IBGE e rodapé completo (`Fonte:` e `Dado gerado em:`).
- Veja a referência visual da tela em `docs/diagnostico_condicao.png`.

### Como adicionar uma nova extração do SISAB (sem mexer nas existentes)

1. **Se for uma nova doença por CID/CIAP:** basta adicionar uma nova entrada em `config/catalogos/morbidades_cid.json` (ou criar um novo JSON em `config/catalogos/` com `"tipo": "cid"`). Nenhum código Python precisa mudar.
2. **Se for um novo tipo de filtro/relatório do portal** (ex.: *Conduta*, *Aleitamento Materno*, *Vacinação*):
   - Crie um arquivo novo em `src/extratores/<novo_tipo>.py` herdando de `ExtratorBase` (`aplicar_filtros`, `sessao_preservada`, `auditar_especifico`).
   - Registre a classe no dicionário `EXTRATORES` em `src/extratores/__init__.py`.
   - Crie um catálogo JSON dedicado em `config/catalogos/<novo_catalogo>.json` com o `prefixo_lote` de quem está coletando.
   - Os extratores `cid.py` e `condicao.py` permanecem intactos.

---

## 4. Pipeline ETL (`E1` a `E6`) e Validações (`V1` a `V6`)

O pipeline segue o desenho padrão do `pipeline_sofia`, usando **Apache Parquet (compressão `zstd`) como formato principal** nas camadas `silver` e `gold` (com flag `--csv` opcional quando for necessário exportar cópias em CSV).

| Etapa | Script | Entrada | Saída Principal | O que faz |
| :---: | :--- | :--- | :--- | :--- |
| **E1** | `etl/e1_conferir_bronze.py` | `data/bronze/` + `registro/registro_bronze.csv` (+ `checkpoint.db` opcional) | `registro/manifesto_bronze.csv`, `registro/relatorio_e1_bronze.json` | Confere 100% de correspondência arquivo × registro (lotes `[A-Z]\d{4}`), valida cabeçalho/rodapé e calcula `sha256` por arquivo e `sha256_lote`. |
| **E2** | `etl/e2_padronizar.py` | `data/bronze/` + `registro/registro_bronze.csv` | `data/silver/silver_sisab_valor.parquet`, `data/silver/relatorio_e2_silver.json` | Grava `silver` em streaming (`pyarrow.ParquetWriter`, `zstd`). Exige exatamente 1 competência por CSV, rodapé `Dado gerado em:` e contagem exata de campos por linha; trata ponto de milhar, preserva `quadrimestre` em `Q1`/`Q2`/`Q3` e diferencia `tipo_coluna` (`cid` vs `condicao`). |
| **E3** | `etl/e3_agregar.py` | `data/silver/silver_sisab_valor.parquet` | `data/gold/gold_sisab_municipio_ano.parquet`, `data/gold/gold_sisab_uf_ano.parquet`, `data/gold/relatorio_e3_gold.json` | Agrega a `silver` em painéis anuais largos e valida conservação exata das somas (`silver == gold_mun == gold_uf`). Módulos `cid` agregam subcódigos no `tema` (ex.: `sifc`); módulos `condicao` abrem uma coluna por condição (`condicao_pre_natal`, `condicao_puerperio_ate_42_dias`, ...). |
| **E4** | `etl/e4_validar.py` | `bronze`, `silver`, `gold` + `referencias/municipios_ibge.csv` | `data/gold/relatorio_e4_validacao.json`, `data/gold/cobertura_v5_por_tema.csv` | Executa `V1`, `V2`, `V4`, `V5` e `V6` (opcional) lendo a `silver` em streaming colunar. Na primeira execução, baixa os 5.571 municípios oficiais do IBGE se ausentes. |
| **E5** | `etl/e5_relatar.py` | Relatórios `E1`–`E4`, `bronze`, `silver`, `gold` | `data/gold/manifestos/manifesto_YYYYMMDD_HHMMSS.json`, `data/gold/mapa_cobertura_uf_ano.csv`, `data/gold/mapa_cobertura_sisab.md` | Gera manifesto consolidado (commit Git, versões do ambiente, hashes `sha256`, resultados e falhas) e os mapas de cobertura temporal e territorial. |
| **E6** | `etl/e6_carregar.py` | `data/bronze/`, `silver_sisab_valor.parquet`, `gold_sisab_*.parquet` | Tabelas `controle.carga`, `bronze.sisab_raw`, `silver.sisab_valor` + log `registro/carga_sisab_<timestamp>.json` | Carrega 1 linha por arquivo em `controle.carga` (`fonte = 'SISAB'`), insere `bronze.sisab_raw` e `silver.sisab_valor` via `COPY` na mesma transação (idempotente por `sha256`) e confere automaticamente as views `gold.sisab_municipio_ano` e `gold.sisab_uf_ano` contra os Parquets da gold. |

### Esquema das camadas padronizadas (Parquet)

- **Silver (`data/silver/silver_sisab_valor.parquet` — formato longo, tipado):**
  `id_consulta (string), arquivo (string), relatorio (string), tema (string), tipo_coluna (string), filtros (string), nivel (string), mun (string), uf (string), ano (int16), mes (int8), quadrimestre (string: Q1|Q2|Q3), competencia (string: AAAAMM), medida (string), valor (int64), data_geracao (string)`
- **Gold municipal (`data/gold/gold_sisab_municipio_ano.parquet` — formato largo):**
  `mun, uf, ano` + uma coluna por indicador (`hepa, sifc, sifg, src, tetn, toxc` e, quando houver dados de condição avaliada, `condicao_<slug_da_condicao>`).
- **Gold estadual (`data/gold/gold_sisab_uf_ano.parquet` — formato largo):**
  `uf, ano` + as mesmas colunas de indicadores.

### Critérios de validação da Etapa E4

- **V1 (Registro completo):** 100% dos arquivos da `bronze` vinculados a um `id_consulta` (`[A-Z]\d{4}`) do registro e 100% dos lotes com arquivos em disco.
- **V2 (Soma territorial):** conservação exata das somas em toda a cadeia (`bronze == silver == soma(municípios) == gold_uf == Brasil`), reconciliando tanto por `tema` quanto por indicador aberto na Gold.
- **V3 (Reprodução cruzada):** ignorada no escopo automatizado atual (`ignorado` no relatório JSON).
- **V4 (Chave válida IBGE):** 100% dos códigos `mun` de 6 dígitos presentes em `referencias/municipios_ibge.csv` e coerentes com a `uf` oficial.
- **V5 (Cobertura):** contabiliza por tema as competências com/sem valor, municípios alcançados e esparsidade `municípios × competências`.
- **V6 (Comparação com outra base — opcional):** ativada via `--base-externa <csv> --v6-tema <indicador>` para comparar `gold_sisab_uf_ano.parquet` com bases externas (ex.: SINAN ou SINASC).

---

## 5. Instalação e Dependências (`.venv`)

O projeto requer **Python 3.10+**.

- **Pipeline ETL (`etl/`) e testes (`tests/`):** requer **`pyarrow`** (leitura/escrita Parquet) e **`pytest`** (para rodar a suíte de testes).
- **Carga no PostgreSQL (`etl/e6_carregar.py`):** requer **`psycopg[binary]`** (v3) ou **`psycopg2-binary`**.
- **Extrator (`main.py` / `src/`):** requer **`playwright`** e o binário do Chromium.
- **Gráficos (`analises/`):** requer **`matplotlib`**.

### Passo a passo (Linux / WSL / macOS)

```bash
git clone <url-do-repositorio>
cd sisab_extractor

python3 -m venv .venv
source .venv/bin/activate

pip install --upgrade pip
pip install pyarrow pytest matplotlib playwright psycopg2-binary
playwright install chromium
```

> **Linux/WSL:** se o Chromium acusar falta de bibliotecas de sistema, execute `playwright install-deps chromium`.

### Passo a passo (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install pyarrow pytest matplotlib playwright psycopg2-binary
playwright install chromium
```

---

## 6. Comandos de Uso

Todos os comandos abaixo devem ser executados a partir da raiz do projeto com o ambiente virtual ativo.

### A. Extração automatizada (Camada Bronze)

```bash
# lista todos os modulos descobertos em config/catalogos/ (tipo, prefixo de lote e janela)
python main.py --listar-modulos

# extrai toda a serie historica para um modulo de CID (lote Jxxxx)
python main.py --modulo sifg

# testa o modulo de Condicao Avaliada com navegador visivel (lote Lxxxx)
python main.py --modulo condicao --limite 3 --headed

# extrai a serie completa de Condicao Avaliada
python main.py --modulo condicao

# executa apenas os modulos de um catalogo especifico, sobrescrevendo prefixo se quiser
python main.py --catalogo config/catalogos/condicoes_avaliadas.json --prefixo-lote L

# exibe o resumo consolidado do checkpoint (downloaded, no_data e error por modulo)
python main.py --status

# valida manualmente um csv especifico da bronze contra a estrategia do modulo
python -m src.auditor data/bronze/sifg/SISAB_sifg_202609_J0001.csv sifg 2026-09
```

> Se a coleta for interrompida (`Ctrl+C` ou queda de rede), basta repetir o mesmo comando: o `data/checkpoint.db` reaproveita o lote do módulo, pula competências já concluídas e retoma da primeira pendente.

### B. Execução do Pipeline ETL (`E1` a `E5`)

```bash
# executa o pipeline completo (E1 -> E2 -> E3 -> E4 -> E5) gerando Parquet na silver e gold
python etl/rodar_etl.py

# gera tambem copias opcionais em CSV ao lado dos arquivos Parquet
python etl/rodar_etl.py --csv

# executa apenas um subconjunto de etapas
python etl/rodar_etl.py --etapas E3 E4 E5

# executa incluindo a comparacao opcional V6 contra uma base externa (ex.: SINAN/SINASC)
python etl/rodar_etl.py --base-externa caminho/para/base_uf_ano.csv --v6-tema sifg --v6-col-valor valor
```

Também é possível rodar qualquer etapa isoladamente:

```bash
python etl/e1_conferir_bronze.py
python etl/e2_padronizar.py               # aceita --manter-zeros, --csv e --sem-registro
python etl/e3_agregar.py                  # aceita --prefixo-indicador sisab_ e --csv
python etl/e4_validar.py                  # aceita --baixar-municipios e --base-externa
python etl/e5_relatar.py
```

### C. Carga no Banco PostgreSQL (Etapa `E6`)

Pré-requisitos no banco (executados uma única vez pelo admin):

1. `database/criar_usuarios.sql` (como superusuário, já cria PostGIS, schemas e privilégios padrão).
2. `database/criar_tabelas_sofia_revisado.sql`, `database/fontes/00_ajustar_controle_carga.sql` e `database/fontes/criar_tabelas_sisab.sql` (sob `SET ROLE sofia_admin;`).
3. `python database/carregar_referencias.py` (preenche `silver.regiao`, `silver.uf` e `silver.municipio`).

**Configuração da conexão (com túnel aberto, sem gravar senha no Git):**

O `etl/e6_carregar.py` aceita `--dsn`, URL direta em `SOFIA_DB_URL` / `DATABASE_URL`, ou as variáveis `SOFIA_DB_HOST`, `SOFIA_DB_PORT`, `SOFIA_DB_NAME`, `SOFIA_DB_USER` e `SOFIA_DB_PASSWORD` (com fallback para `PG*`):

```bash
# Linux / WSL (lendo a senha sem exibir na tela)
export SOFIA_DB_HOST="127.0.0.1"
export SOFIA_DB_PORT="30544"
export SOFIA_DB_NAME="rede_sofia"
export SOFIA_DB_USER="sofia_carga"
read -s -p "Senha: " SOFIA_DB_PASSWORD && export SOFIA_DB_PASSWORD && echo
```

```powershell
# Windows PowerShell (lendo a senha de forma segura)
$env:SOFIA_DB_HOST = "127.0.0.1"
$env:SOFIA_DB_PORT = "30544"
$env:SOFIA_DB_NAME = "rede_sofia"
$env:SOFIA_DB_USER = "sofia_carga"
$sec = Read-Host 'Senha' -AsSecureString
$env:SOFIA_DB_PASSWORD = [Runtime.InteropServices.Marshal]::PtrToStringBSTR([Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec))
```

*(Alternativa via URL do túnel: defina `SOFIA_DB_URL` na sessão do terminal sem salvar em arquivo versionado.)*

**Execução da carga (mesmo código para lotes `J` e `L`):**

```bash
# 1. simulacao offline sem banco (valida CSVs da bronze x silver Parquet e hashes)
python etl/e6_carregar.py --prefixo-lote J --simular

# 2. carga dos 6 modulos por CID (lotes J0001..J0006)
python etl/e6_carregar.py --prefixo-lote J

# 3. carga do modulo Condicao Avaliada (lotes Lxxxx - Leticia) com o mesmo script
python etl/e6_carregar.py --prefixo-lote L

# 4. conferencia das cargas no banco (K1 a K5) usando o manifesto E2 do SISAB
python database/conferir_cargas.py --manifesto SISAB=data/silver/relatorio_e2_silver.json
```

> **Idempotência e garantia de integridade:** cada CSV mensal roda em transação única (`controle.carga` → `COPY bronze.sisab_raw` → `COPY silver.sisab_valor` com `id_bronze`). Arquivos já concluídos com o mesmo `sha256` são pulados automaticamente; se um arquivo falhar, sua transação é desfeita sem deixar dados parciais. Ao final, as views `gold.sisab_municipio_ano` e `gold.sisab_uf_ano` são conferidas contra os Parquets da gold.

### D. Testes automatizados e gráficos

```bash
# executa toda a suite de testes (extratores, auditor, checkpoint, E2, E6 e integracao E1..E5)
pytest -v tests/

# gera os graficos de morbidade por regiao a partir da gold em Parquet
python analises/grafico_morbidade_regiao.py
```

---

## 7. Resultados Reais da Coleta e do Pipeline (`2013-04` a `2026-10`)

Todas as 6 morbidades por CID catalogadas foram extraídas integralmente na janela de `2013-04` a `2026-10` (**163 competências por módulo**, totalizando **978 consultas** fechadas com **0 erros finais**) e processadas de ponta a ponta pelo `etl/rodar_etl.py` em **~4,5 segundos** gerando arquivos Parquet comprimidos (`zstd`).

### Consolidação por módulo (`Bronze` → `Silver` → `Gold` / `V5`)

| Módulo | Lote | Agravo | CSVs (`downloaded`) | `no_data` | Linhas Bronze | Linhas Silver | Atendimentos Somados | Municípios Únicos (`%` de 5.571) | Primeira – Última Comp. |
| :--- | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `sifg` | `J0001` | Sífilis em Gestante | 150 | 13 | 32.654 | 32.654 | 86.392 | 3.625 (65,1%) | `2014-05` – `2026-10` |
| `hepa` | `J0002` | Hepatites Virais | 137 | 26 | 977 | 977 | 1.295 | 440 (7,9%) | `2014-09` – `2026-10` |
| `src` | `J0003` | Síndrome da Rubéola Congênita | 146 | 17 | 3.512 | 3.512 | 4.656 | 886 (15,9%) | `2014-01` – `2026-10` |
| `tetn` | `J0004` | Tétano Neonatal | 84 | 79 | 132 | 132 | 167 | 89 (1,6%) | `2014-06` – `2026-09` |
| `toxc` | `J0005` | Toxoplasmose Congênita | 148 | 15 | 19.453 | 19.453 | 31.294 | 3.130 (56,2%) | `2014-02` – `2026-10` |
| `sifc` | `J0006` | Sífilis Congênita | 153 | 10 | 40.993 | 53.603 | 117.815 | 4.234 (76,0%) | `2013-11` – `2026-10` |
| **Total** | — | **6 morbidades** | **818** | **160** | **97.721** | **110.331** | **241.619** | **4.946 únicos (88,8%)** | **`2013-11` – `2026-10`** |

### Síntese das saídas e validações do pipeline (`E1`–`E5`)

- **E1:** `818/818` CSVs da bronze conciliados com os `6/6` lotes do registro (`97.721` linhas municipais auditadas, `0` erros).
- **E2:** `110.331` linhas geradas em `data/silver/silver_sisab_valor.parquet` (**4,0 MB** em `zstd`, contra ~38 MB em CSV), `356.327` células zeradas omitidas e `0` valores inválidos.
- **E3:** `gold_sisab_municipio_ano.parquet` (**93 KB**, `24.565` linhas, `4.946` municípios únicos) e `gold_sisab_uf_ano.parquet` (**5,8 KB**, `344` linhas, `27` UFs, `2013`–`2026`), com 100% de conservação das somas (`241.619` atendimentos).
- **E4:**
  - `V1` (registro completo): **aprovado** (`818/818` arquivos, `6/6` lotes).
  - `V2` (soma territorial): **aprovado** (`0` divergências entre bronze, silver, municípios, UFs e Brasil).
  - `V3` (reprodução cruzada): `ignorado`.
  - `V4` (chave válida IBGE): **aprovado** (`4.946/4.946` municípios = `100,00%` válidos contra `referencias/municipios_ibge.csv`).
  - `V5` (cobertura): **informado** (`95,49%` a `99,99%` de células `município × mês` sem ocorrência).
  - `V6` (base externa): `nao_executado` (disponível sob demanda via `--base-externa`).
- **E5:** `2.268` linhas geradas em `data/gold/mapa_cobertura_uf_ano.csv`, resumo em `data/gold/mapa_cobertura_sisab.md` e manifesto consolidado em `data/gold/manifestos/` com `0` falhas.

### Por que meses `no_data` demoram bem mais que meses com dados na extração?

- **Quando há dados (`downloaded`):** o servidor devolve diretamente o fluxo `text/csv` (HTTP `200`) na sessão já aberta, sem recarregar a página — em média entre `3,5 s` e `6,0 s` por competência.
- **Quando não há dados (`no_data`):** além da resposta HTTP `204`, o *postback* JSF do SISAB força o recarregamento completo da página (~6 MB de HTML), e o coletor precisa aguardar o DOM estabilizar e verificar se os filtros sobreviveram (recriando a sessão se o formulário tiver sido limpo).
