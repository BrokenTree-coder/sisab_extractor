-- =====================================================================
-- SOFIA - modelo de dados revisado (PostgreSQL + PostGIS)
-- Camadas: controle, bronze, silver, gold
--
-- STATUS: versao preliminar para revisao. Alvo: banco VAZIO.
--   * Nao altera nem remove nada de um banco que ja tenha o modelo antigo:
--     se detectar silver.municipio.codigo_ibge, o script ABORTA.
--   * CREATE ... IF NOT EXISTS evita erro de nome repetido, mas NAO
--     atualiza tabelas ja existentes com estrutura diferente.
--     Portanto, este script nao e uma migracao.
--
-- Evidencias usadas: esquema de Dataset1_2022 / prematuros_2020,
-- perfil das colunas de 2022, linkage_pipeline.txt e d1_novo (v2.0).
-- Pontos NAO confirmados estao marcados com "PENDENTE".
-- Comentarios sem acento de proposito (evita problema de codificacao).
-- =====================================================================

-- Pre-requisito: criar_usuarios.sql (como superusuario) ja instala o PostGIS;
-- com a extensao existente, IF NOT EXISTS funciona mesmo sob SET ROLE sofia_admin.
CREATE EXTENSION IF NOT EXISTS postgis;

-- Protecao contra banco com o modelo antigo -----------------------------
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'silver'
                 AND table_name   = 'municipio'
                 AND column_name  = 'codigo_ibge') THEN
        RAISE EXCEPTION
          'Modelo antigo detectado (silver.municipio.codigo_ibge). '
          'Use um banco vazio ou faca a migracao antes de aplicar este script.';
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS controle;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- =====================================================================
-- 1. CONTROLE
-- =====================================================================

-- Uma linha por (fonte, arquivo). O Dataset1 traz SINASC e SIM na mesma
-- linha; a carga registra duas entradas para o mesmo arquivo.
CREATE TABLE IF NOT EXISTS controle.carga (
    id_carga           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fonte              TEXT        NOT NULL CHECK (fonte IN ('SINASC', 'SIM')),
    ano                SMALLINT    NOT NULL,
    uf                 CHAR(2),                     -- nulo = arquivo nacional
    arquivo            TEXT        NOT NULL,
    hash_arquivo       TEXT        NOT NULL,        -- SHA-256, evita recarga duplicada
    linhas_origem      BIGINT,
    linhas_carregadas  BIGINT,
    status             TEXT        NOT NULL DEFAULT 'iniciada'
                       CHECK (status IN ('iniciada', 'concluida', 'falhou')),
    iniciada_em        TIMESTAMPTZ NOT NULL DEFAULT now(),
    concluida_em       TIMESTAMPTZ,
    observacao         TEXT,
    UNIQUE (fonte, arquivo, hash_arquivo)
);

-- Parametros espelham linkage_pipeline.py / d1_novo (vincular / selecionar_obitos /
-- classificar). Cada execucao fica isolada: resultados de execucoes
-- diferentes nunca se misturam.
CREATE TABLE IF NOT EXISTS controle.execucao_vinculo (
    id_execucao         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ano_nascimento      SMALLINT    NOT NULL,
    executada_em        TIMESTAMPTZ NOT NULL DEFAULT now(),
    versao_pipeline     TEXT,
    taxa_esperada       NUMERIC(4,3),
    seed                INTEGER,
    peso_minimo         NUMERIC(6,2) NOT NULL DEFAULT -10.0,
    peso_sem_vinculo    NUMERIC(6,2),
    margem_min          NUMERIC(6,2),
    p_alto              NUMERIC(4,3) NOT NULL DEFAULT 0.950,
    p_baixo             NUMERIC(4,3) NOT NULL DEFAULT 0.500,
    max_dias_obito      SMALLINT    NOT NULL DEFAULT 27,
    mesmo_ano           BOOLEAN     NOT NULL DEFAULT TRUE,
    seguimento_anos     SMALLINT    NOT NULL DEFAULT 0 CHECK (seguimento_anos >= 0),
    usar_naturalidade   BOOLEAN     NOT NULL DEFAULT FALSE,
    n_nascimentos       INTEGER,
    n_obitos            INTEGER,
    n_pares_candidatos  INTEGER,
    n_vinculados        INTEGER,
    status              TEXT        NOT NULL DEFAULT 'iniciada'
                        CHECK (status IN ('iniciada', 'concluida', 'falhou')),
    oficial             BOOLEAN     NOT NULL DEFAULT FALSE,  -- alimenta a gold
    observacao          TEXT,
    CHECK (p_baixo <= p_alto)
);
-- No maximo uma execucao oficial por ano de nascimento
CREATE UNIQUE INDEX IF NOT EXISTS uq_execucao_oficial_ano
    ON controle.execucao_vinculo (ano_nascimento) WHERE oficial;

-- =====================================================================
-- 2. BRONZE
-- =====================================================================

-- Legado preservado (mesma definicao do modelo antigo)
CREATE TABLE IF NOT EXISTS bronze.dataset1 (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    arquivo_origem  TEXT        NOT NULL,
    ano_arquivo     SMALLINT,
    registro        JSONB       NOT NULL,
    carregado_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS bronze.prematuros (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    arquivo_origem  TEXT        NOT NULL,
    ano_arquivo     SMALLINT,
    registro        JSONB       NOT NULL,
    carregado_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Novas: registro cru (colunas SINASC_* / SIM_* do parquet), uma linha por
-- registro do arquivo. O esquema varia entre anos (2000-2013 x 2014+),
-- por isso JSONB.
-- PENDENTE: estimar espaco (299 colunas de texto x ~67 milhoes de linhas).
CREATE TABLE IF NOT EXISTS bronze.sinasc_raw (
    id_bronze      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_carga       BIGINT   NOT NULL REFERENCES controle.carga (id_carga),
    linha_arquivo  INTEGER  NOT NULL,
    registro       JSONB    NOT NULL,
    UNIQUE (id_carga, linha_arquivo)
);
CREATE TABLE IF NOT EXISTS bronze.sim_raw (
    id_bronze      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_carga       BIGINT   NOT NULL REFERENCES controle.carga (id_carga),
    linha_arquivo  INTEGER  NOT NULL,
    registro       JSONB    NOT NULL,
    UNIQUE (id_carga, linha_arquivo)
);

-- =====================================================================
-- 3. SILVER - referencias territoriais e de estabelecimento
-- =====================================================================

CREATE TABLE IF NOT EXISTS silver.regiao (
    cod_regiao  SMALLINT PRIMARY KEY,               -- codigo IBGE 1..5
    nome        TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS silver.uf (
    cod_uf      SMALLINT PRIMARY KEY,               -- codigo IBGE (11..53)
    sigla       CHAR(2)  NOT NULL UNIQUE,
    nome        TEXT     NOT NULL,
    cod_regiao  SMALLINT NOT NULL REFERENCES silver.regiao (cod_regiao)
);

-- Chave = codigo de 6 digitos (o usado em SINASC/SIM); cod_ibge7 e atributo.
-- Os 6 digitos ja vem assim nos parquets; cod_ibge7 NAO esta nos parquets
-- (vem de tabela do IBGE).
CREATE TABLE IF NOT EXISTS silver.municipio (
    cod_municipio            CHAR(6)  PRIMARY KEY CHECK (cod_municipio ~ '^[0-9]{6}$'),
    cod_ibge7                CHAR(7)  UNIQUE CHECK (cod_ibge7 ~ '^[0-9]{7}$'),
    nome                     TEXT     NOT NULL,
    cod_uf                   SMALLINT NOT NULL REFERENCES silver.uf (cod_uf),
    ano_extincao             SMALLINT,
    cod_municipio_sucessor   CHAR(6)  REFERENCES silver.municipio (cod_municipio),
    latitude                 NUMERIC(9,6),
    longitude                NUMERIC(9,6),
    altitude_m               NUMERIC(8,2),
    area_km2                 NUMERIC(12,3),
    geom                     geometry(MultiPolygon, 4674),  -- malha IBGE; pode ficar nulo
    geom_sede                geometry(Point, 4674)
);
CREATE INDEX IF NOT EXISTS idx_municipio_uf        ON silver.municipio (cod_uf);
CREATE INDEX IF NOT EXISTS idx_municipio_geom      ON silver.municipio USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_municipio_geom_sede ON silver.municipio USING GIST (geom_sede);

-- CNES: os parquets trazem 6 a 9 caracteres com ".0" (ex.: '26794.0').
-- PENDENTE: confirmar se CNES de 6 digitos deve receber zero a esquerda.
CREATE TABLE IF NOT EXISTS silver.estabelecimento (
    cnes           CHAR(7) PRIMARY KEY CHECK (cnes ~ '^[0-9]{7}$'),
    nome           TEXT,
    cod_municipio  CHAR(6) REFERENCES silver.municipio (cod_municipio)
);

-- Aceita categoria (3 caracteres) e subcategoria (4): SIM_CAUSABAS tem 3 ou 4.
-- Codigos presentes nos dados e ausentes da lista oficial devem entrar com
-- descricao NULA (PENDENTE: definir essa regra de carga).
CREATE TABLE IF NOT EXISTS silver.cid10 (
    codigo     VARCHAR(4) PRIMARY KEY CHECK (length(codigo) BETWEEN 3 AND 4),
    descricao  TEXT,
    nivel      TEXT GENERATED ALWAYS AS (
                   CASE WHEN length(codigo) = 3 THEN 'categoria' ELSE 'subcategoria' END
               ) STORED
);

-- =====================================================================
-- 4. SILVER - dominios (codigo + descricao)
-- Carga a partir dos pares distintos das colunas def_* dos parquets.
-- Os dominios precisam estar carregados ANTES de nascimento/obito.
-- Codigo em VARCHAR(2) porque os parquets sao 100% texto (PENDENTE:
-- confirmar no dicionario do SINASC/SIM se algum dominio usa letras).
-- =====================================================================

CREATE TABLE IF NOT EXISTS silver.dom_sexo                  (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_raca_cor              (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_estado_civil          (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_escolaridade          (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_local_nascimento      (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_local_ocorrencia_obito(codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_gravidez              (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_gestacao              (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_parto                 (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_consultas_prenatal    (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_anomalia_declarada    (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS silver.dom_tipo_obito            (codigo VARCHAR(2) PRIMARY KEY, descricao TEXT NOT NULL);

-- =====================================================================
-- 5. SILVER - nascimento (SINASC) e obito (SIM)
-- Tipos: os parquets trazem tudo como texto ("39.0", "4042022"); a
-- normalizacao deve converter ANTES da carga (datas com zero a
-- esquerda para 8 digitos; numeros sem ".0"; -1 em IDADE_OBITO vira NULL).
-- =====================================================================

CREATE TABLE IF NOT EXISTS silver.nascimento (
    id_nascimento             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_bronze                 BIGINT   NOT NULL UNIQUE REFERENCES bronze.sinasc_raw (id_bronze),
    id_pipeline               TEXT,              -- id_nasc da pipeline, ex.: RN2022_0000001
    data_nascimento           DATE,
    ano_nascimento            SMALLINT GENERATED ALWAYS AS
                                  (EXTRACT(YEAR FROM data_nascimento)::smallint) STORED,
    cod_municipio_nascimento  CHAR(6)  REFERENCES silver.municipio (cod_municipio),
    cod_municipio_residencia  CHAR(6)  REFERENCES silver.municipio (cod_municipio),
    cnes                      CHAR(7)  REFERENCES silver.estabelecimento (cnes),
    local_nascimento          VARCHAR(2) REFERENCES silver.dom_local_nascimento (codigo),
    sexo                      VARCHAR(2) REFERENCES silver.dom_sexo (codigo),
    raca_cor                  VARCHAR(2) REFERENCES silver.dom_raca_cor (codigo),
    peso_gramas               SMALLINT CHECK (peso_gramas >= 0),
    semanas_gestacao          SMALLINT CHECK (semanas_gestacao BETWEEN 0 AND 60), -- nulo antes de 2010
    gestacao                  VARCHAR(2) REFERENCES silver.dom_gestacao (codigo),
    gravidez                  VARCHAR(2) REFERENCES silver.dom_gravidez (codigo),
    parto                     VARCHAR(2) REFERENCES silver.dom_parto (codigo),
    consultas_prenatal        VARCHAR(2) REFERENCES silver.dom_consultas_prenatal (codigo),
    apgar1                    SMALLINT CHECK (apgar1 BETWEEN 0 AND 10),
    apgar5                    SMALLINT CHECK (apgar5 BETWEEN 0 AND 10),
    idade_mae                 SMALLINT CHECK (idade_mae >= 0),
    estado_civil_mae          VARCHAR(2) REFERENCES silver.dom_estado_civil (codigo),
    escolaridade_mae          VARCHAR(2) REFERENCES silver.dom_escolaridade (codigo),
    qtd_filhos_vivos          SMALLINT CHECK (qtd_filhos_vivos >= 0),
    qtd_filhos_mortos         SMALLINT CHECK (qtd_filhos_mortos >= 0),
    anomalia_declarada        VARCHAR(2) REFERENCES silver.dom_anomalia_declarada (codigo)
);
CREATE INDEX IF NOT EXISTS idx_nasc_data        ON silver.nascimento (data_nascimento);
CREATE INDEX IF NOT EXISTS idx_nasc_ano_mun_res ON silver.nascimento (ano_nascimento, cod_municipio_residencia);
CREATE INDEX IF NOT EXISTS idx_nasc_mun_nasc    ON silver.nascimento (cod_municipio_nascimento);
CREATE INDEX IF NOT EXISTS idx_nasc_cnes        ON silver.nascimento (cnes);
CREATE INDEX IF NOT EXISTS idx_nasc_id_pipeline ON silver.nascimento (id_pipeline);

CREATE UNIQUE INDEX IF NOT EXISTS uq_nascimento_id_pipeline
    ON silver.nascimento (id_pipeline)
    WHERE id_pipeline IS NOT NULL;

CREATE TABLE IF NOT EXISTS silver.obito (
    id_obito                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_bronze                 BIGINT   NOT NULL UNIQUE REFERENCES bronze.sim_raw (id_bronze),
    id_pipeline               TEXT,              -- id_obito da pipeline, ex.: RN2022_0000001
    data_obito                DATE,
    data_nascimento           DATE,
    ano_obito                 SMALLINT GENERATED ALWAYS AS
                                  (EXTRACT(YEAR FROM data_obito)::smallint) STORED,
    tipo_obito                VARCHAR(2) REFERENCES silver.dom_tipo_obito (codigo),
    idade_obito_dias          INTEGER  CHECK (idade_obito_dias >= 0),
    cod_municipio_residencia  CHAR(6)  REFERENCES silver.municipio (cod_municipio),
    cod_municipio_ocorrencia  CHAR(6)  REFERENCES silver.municipio (cod_municipio),
    local_ocorrencia          VARCHAR(2) REFERENCES silver.dom_local_ocorrencia_obito (codigo),
    cnes_ocorrencia           CHAR(7)  REFERENCES silver.estabelecimento (cnes),
    causa_basica              VARCHAR(4) REFERENCES silver.cid10 (codigo),
    sexo                      VARCHAR(2) REFERENCES silver.dom_sexo (codigo),
    raca_cor                  VARCHAR(2) REFERENCES silver.dom_raca_cor (codigo),
    estado_civil              VARCHAR(2) REFERENCES silver.dom_estado_civil (codigo),
    escolaridade              VARCHAR(2) REFERENCES silver.dom_escolaridade (codigo),
    peso_gramas               SMALLINT CHECK (peso_gramas >= 0),
    idade_mae                 SMALLINT CHECK (idade_mae >= 0),
    qtd_filhos_vivos          SMALLINT CHECK (qtd_filhos_vivos >= 0),
    qtd_filhos_mortos         SMALLINT CHECK (qtd_filhos_mortos >= 0),
    gestacao                  VARCHAR(2) REFERENCES silver.dom_gestacao (codigo),
    gravidez                  VARCHAR(2) REFERENCES silver.dom_gravidez (codigo),
    parto                     VARCHAR(2) REFERENCES silver.dom_parto (codigo)
);
CREATE INDEX IF NOT EXISTS idx_obito_data        ON silver.obito (data_obito);
CREATE INDEX IF NOT EXISTS idx_obito_mun_res     ON silver.obito (cod_municipio_residencia);
CREATE INDEX IF NOT EXISTS idx_obito_mun_ocor    ON silver.obito (cod_municipio_ocorrencia);
CREATE INDEX IF NOT EXISTS idx_obito_causa       ON silver.obito (causa_basica);
CREATE INDEX IF NOT EXISTS idx_obito_id_pipeline ON silver.obito (id_pipeline);

CREATE UNIQUE INDEX IF NOT EXISTS uq_obito_id_pipeline
    ON silver.obito (id_pipeline)
    WHERE id_pipeline IS NOT NULL;

-- 1FN: um codigo por linha.
-- SINASC_CODANOMAL vem concatenado em blocos de 4 caracteres (Q699Q690...).
-- PENDENTE: confirmar que todos os blocos sao CID-10 (capitulo Q) no dicionario.
CREATE TABLE IF NOT EXISTS silver.nascimento_anomalia (
    id_nascimento  BIGINT     NOT NULL REFERENCES silver.nascimento (id_nascimento),
    ordem          SMALLINT   NOT NULL CHECK (ordem >= 1),
    cod_cid10      VARCHAR(4) NOT NULL REFERENCES silver.cid10 (codigo),
    PRIMARY KEY (id_nascimento, ordem)
);
CREATE INDEX IF NOT EXISTS idx_nasc_anom_cid ON silver.nascimento_anomalia (cod_cid10);

-- SIM_LINHAA..D e SIM_LINHAII: codigos com prefixo '*' (retirar na carga),
-- concatenados (5, 10 ou 15 caracteres = 1, 2 ou 3 codigos).
-- A causa basica fica em silver.obito.causa_basica.
CREATE TABLE IF NOT EXISTS silver.obito_causa (
    id_obito   BIGINT     NOT NULL REFERENCES silver.obito (id_obito),
    linha      VARCHAR(2) NOT NULL CHECK (linha IN ('A', 'B', 'C', 'D', 'II')),
    ordem      SMALLINT   NOT NULL CHECK (ordem >= 1),
    cod_cid10  VARCHAR(4) NOT NULL REFERENCES silver.cid10 (codigo),
    PRIMARY KEY (id_obito, linha, ordem)
);
CREATE INDEX IF NOT EXISTS idx_obito_causa_cid ON silver.obito_causa (cod_cid10);

-- Vinculo nascimento-obito: cada execucao e isolada e 1:1 por execucao.
-- Classes e colunas de auditoria alinhadas ao d1_novo (v2.0), mantendo
-- compatibilidade retroativa com as 3 classes originais do d1.
CREATE TABLE IF NOT EXISTS silver.vinculo_nasc_obito (
    id_execucao                BIGINT NOT NULL REFERENCES controle.execucao_vinculo (id_execucao),
    id_obito                   BIGINT NOT NULL REFERENCES silver.obito (id_obito),
    id_nascimento              BIGINT NOT NULL REFERENCES silver.nascimento (id_nascimento),
    match_weight               DOUBLE PRECISION NOT NULL,
    match_probability          DOUBLE PRECISION NOT NULL CHECK (match_probability BETWEEN 0 AND 1),
    n_candidatos               INTEGER,
    margem_peso                DOUBLE PRECISION,
    sexo_diferente             BOOLEAN,
    obito_antes_do_nascimento  BOOLEAN,
    n_pistas_obito             SMALLINT CHECK (n_pistas_obito >= 0),
    classe                     TEXT NOT NULL
                               CHECK (classe IN (
                                   'vinculado', 'possivel', 'nao_vinculado',
                                   'ambiguo', 'inconsistente'
                               )),
    PRIMARY KEY (id_execucao, id_obito),
    UNIQUE (id_execucao, id_nascimento)
);
CREATE INDEX IF NOT EXISTS idx_vinculo_nasc ON silver.vinculo_nasc_obito (id_nascimento);

-- =====================================================================
-- 6. GOLD
-- =====================================================================

-- A pipeline (README de pipeline_sofia, prematuridade.py) aplica DUAS regras:
--   historica: usa idade gestacional (37 semanas) e peso (2.500 g), 5 classes;
--   clinica:   so idade gestacional < 37 semanas; gestacao ignorada = NULL.
-- As 5 classes da regra historica estao descritas no README da pipeline.
-- PENDENTE: conferir se os codigos 0..3 de SINASC_parto_prematuro do Dataset1
-- correspondem a estas classes (ver prematuridade.py).
CREATE TABLE IF NOT EXISTS gold.dom_classificacao_prematuridade (
    codigo     TEXT PRIMARY KEY,
    descricao  TEXT NOT NULL
);
INSERT INTO gold.dom_classificacao_prematuridade (codigo, descricao) VALUES
    ('Prematuro',         'Gestacao abaixo de 37 semanas e peso abaixo de 2.500 g'),
    ('Inconclusivo-IG',   'Gestacao abaixo de 37 semanas com peso de 2.500 g ou mais'),
    ('Inconclusivo-Peso', 'Peso abaixo de 2.500 g nos demais casos'),
    ('Termo',             'Demais casos (com peso informado)'),
    ('Ausente',           'Sem peso informado')
ON CONFLICT (codigo) DO NOTHING;

CREATE TABLE IF NOT EXISTS gold.prematuridade (
    id_nascimento            BIGINT PRIMARY KEY REFERENCES silver.nascimento (id_nascimento),
    classificacao_historica  TEXT   NOT NULL REFERENCES gold.dom_classificacao_prematuridade (codigo),
    prematuro_clinico        BOOLEAN,   -- TRUE se gestacao < 37 semanas; NULL = gestacao ignorada
    versao_regra             TEXT   NOT NULL,
    calculado_em             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Taxa por mil nascidos vivos, base = municipio de residencia da mae.
CREATE TABLE IF NOT EXISTS gold.indicador_mortalidade_neonatal (
    id_execucao               BIGINT  NOT NULL REFERENCES controle.execucao_vinculo (id_execucao),
    cod_municipio_residencia  CHAR(6) NOT NULL REFERENCES silver.municipio (cod_municipio),
    nascidos_vivos            INTEGER NOT NULL CHECK (nascidos_vivos >= 0),
    obitos_neonatais          INTEGER NOT NULL CHECK (obitos_neonatais >= 0),
    taxa_por_mil              NUMERIC(8,2) GENERATED ALWAYS AS (
                                  CASE WHEN nascidos_vivos > 0
                                       THEN round(obitos_neonatais * 1000.0 / nascidos_vivos, 2)
                                  END
                              ) STORED,
    PRIMARY KEY (id_execucao, cod_municipio_residencia)
);

-- Uma linha por nascimento: so usa a execucao OFICIAL do ano do nascimento
-- e so pares 'vinculado'. Nao duplica nascimentos porque (a) so ha uma
-- execucao oficial por ano e (b) UNIQUE (id_execucao, id_nascimento).
CREATE OR REPLACE VIEW gold.completo AS
SELECT n.id_nascimento,
       n.data_nascimento,
       n.ano_nascimento,
       n.cod_municipio_nascimento,
       n.cod_municipio_residencia,
       n.peso_gramas,
       n.semanas_gestacao,
       p.classificacao_historica,
       p.prematuro_clinico,
       v.id_execucao,
       v.match_probability,
       o.id_obito,
       o.data_obito,
       o.idade_obito_dias,
       o.causa_basica
FROM silver.nascimento n
LEFT JOIN controle.execucao_vinculo ex
       ON ex.oficial AND ex.ano_nascimento = n.ano_nascimento
LEFT JOIN silver.vinculo_nasc_obito v
       ON v.id_execucao = ex.id_execucao
      AND v.id_nascimento = n.id_nascimento
      AND v.classe = 'vinculado'
LEFT JOIN silver.obito o ON o.id_obito = v.id_obito
LEFT JOIN gold.prematuridade p ON p.id_nascimento = n.id_nascimento;

-- Conferencia: lista as tabelas criadas
SELECT table_schema AS camada, table_name AS tabela
FROM information_schema.tables
WHERE table_schema IN ('controle', 'bronze', 'silver', 'gold')
  AND table_type = 'BASE TABLE'
ORDER BY CASE table_schema WHEN 'controle' THEN 0 WHEN 'bronze' THEN 1
                           WHEN 'silver' THEN 2 ELSE 3 END, table_name;
