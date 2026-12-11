-- =====================================================================
-- SOFIA - esquema do SISAB (PostgreSQL)
-- Camadas: bronze, silver, gold
--
-- Pre-requisitos:
--   * criar_tabelas_sofia_revisado.sql: controle.carga (id_carga),
--     silver.municipio (cod_municipio) e silver.uf (cod_uf, sigla).
--   * 00_ajustar_controle_carga.sql: libera 'SISAB' em controle.carga.fonte.
--
-- Condicoes avaliadas (S2 - alinhado com Leticia):
--   Na camada silver (formato longo), todas as condicoes ja cabem sem
--   alterar o esquema (tema = 'condicao', tipo_coluna = 'condicao',
--   medida = rotulo original do CSV em UTF-8).
--   Na camada gold, foram incluidas as 6 condicoes selecionadas:
--     condicao_pre_natal, condicao_puerperio_ate_42_dias,
--     condicao_puericultura, condicao_saude_sexual_e_reprodutiva,
--     condicao_doencas_transmissiveis_dst, condicao_desnutricao.
--   Todas respeitam o limite de 63 bytes de identificadores do PostgreSQL
--   e seguem exatamente o padrao condicao_<slug> de etl/e3_agregar.py.
--
-- Nota sobre a camada gold:
--   Definida como VIEW sobre silver.sisab_valor para garantir sincronia
--   automatica (conservacao das somas V2) e facilitar evolucao das colunas.
--   Caso o volume cresca e as consultas fiquem lentas, pode ser convertida
--   para MATERIALIZED VIEW mantendo o mesmo SELECT e criando indice unico
--   em (cod_municipio, ano) / (uf, ano).
--
-- Codificacao: salvar/executar em UTF-8 (os literais de s.medida nas views
-- gold correspondem aos rotulos acentuados padronizados pela etapa E2).
-- Comentarios sem acento de proposito.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- =====================================================================
-- 1. BRONZE
-- =====================================================================

-- Registro bruto linha a linha dos CSVs mensais do SISAB.
-- Cada arquivo corresponde a um lote (ex.: J0001, L0001) e uma competencia
-- mensal (AAAAMM), com os campos originais preservados em JSONB.
CREATE TABLE IF NOT EXISTS bronze.sisab_raw (
    id_bronze      BIGINT   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_carga       BIGINT   NOT NULL REFERENCES controle.carga (id_carga),
    lote           CHAR(5)  NOT NULL CHECK (lote ~ '^[A-Z][0-9]{4}$'),
    competencia    CHAR(6)  NOT NULL CHECK (competencia ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),
    linha_arquivo  INTEGER  NOT NULL CHECK (linha_arquivo >= 1),
    registro       JSONB    NOT NULL,
    UNIQUE (id_carga, linha_arquivo)
);

CREATE INDEX IF NOT EXISTS idx_sisab_raw_carga
    ON bronze.sisab_raw (id_carga);
CREATE INDEX IF NOT EXISTS idx_sisab_raw_lote_competencia
    ON bronze.sisab_raw (lote, competencia);

-- =====================================================================
-- 2. SILVER
-- =====================================================================

-- Tabela longa padronizada, espelhando silver_sisab_valor.parquet (etapa E2),
-- com cod_municipio CHAR(6) referenciando silver.municipio.
--
-- Decisao de linhagem: id_bronze e id_carga sao NOT NULL para garantir
-- rastreabilidade obrigatoria (controle.carga -> bronze.sisab_raw -> silver).
-- Relacao bronze -> silver e 1:N (nao ha UNIQUE em id_bronze), pois uma
-- unica linha municipal do CSV bruto pode gerar varias medidas (ex.: 10
-- subcodigos CID em sifc ou 22 condicoes em condicao).
CREATE TABLE IF NOT EXISTS silver.sisab_valor (
    id_sisab_valor  BIGINT   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_bronze       BIGINT   NOT NULL REFERENCES bronze.sisab_raw (id_bronze),
    id_carga        BIGINT   NOT NULL REFERENCES controle.carga (id_carga),
    id_consulta     CHAR(5)  NOT NULL CHECK (id_consulta ~ '^[A-Z][0-9]{4}$'),
    arquivo         TEXT     NOT NULL,
    relatorio       TEXT     NOT NULL,
    tema            TEXT     NOT NULL,
    tipo_coluna     TEXT     NOT NULL CHECK (tipo_coluna IN ('cid', 'condicao')),
    filtros         TEXT,
    nivel           TEXT     NOT NULL,
    cod_municipio   CHAR(6)  NOT NULL REFERENCES silver.municipio (cod_municipio),
    uf              CHAR(2)  NOT NULL,
    ano             SMALLINT NOT NULL CHECK (ano BETWEEN 2000 AND 2100),
    mes             SMALLINT NOT NULL CHECK (mes BETWEEN 1 AND 12),
    quadrimestre    CHAR(2)  NOT NULL CHECK (quadrimestre IN ('Q1', 'Q2', 'Q3')),
    competencia     CHAR(6)  NOT NULL CHECK (competencia ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),
    medida          TEXT     NOT NULL,
    valor           BIGINT   NOT NULL CHECK (valor >= 0),
    data_geracao    TEXT,
    UNIQUE (id_consulta, cod_municipio, competencia, medida)
);

CREATE INDEX IF NOT EXISTS idx_sisab_valor_bronze
    ON silver.sisab_valor (id_bronze);
CREATE INDEX IF NOT EXISTS idx_sisab_valor_carga
    ON silver.sisab_valor (id_carga);
CREATE INDEX IF NOT EXISTS idx_sisab_valor_mun_ano
    ON silver.sisab_valor (cod_municipio, ano);
CREATE INDEX IF NOT EXISTS idx_sisab_valor_tema_ano
    ON silver.sisab_valor (tema, ano);
CREATE INDEX IF NOT EXISTS idx_sisab_valor_tipo_tema_ano
    ON silver.sisab_valor (tipo_coluna, tema, ano);
CREATE INDEX IF NOT EXISTS idx_sisab_valor_competencia
    ON silver.sisab_valor (competencia);

-- =====================================================================
-- 3. GOLD
-- =====================================================================

-- Painel anual por municipio sobre silver.sisab_valor, equivalente a
-- gold_sisab_municipio_ano.parquet (etapa E3).
-- Modulos tipo 'cid' agregam todos os subcodigos no respectivo tema
-- (ex.: sifc soma A50 e A500..A509).
-- Modulo tipo 'condicao' abre uma coluna por condicao selecionada (S2).
CREATE OR REPLACE VIEW gold.sisab_municipio_ano AS
SELECT
    s.cod_municipio,
    u.sigla AS uf,
    s.ano,
    -- Morbidades por CID (lotes Jxxxx)
    COALESCE(SUM(s.valor) FILTER (WHERE s.tipo_coluna = 'cid' AND s.tema = 'hepa'), 0)::bigint AS hepa,
    COALESCE(SUM(s.valor) FILTER (WHERE s.tipo_coluna = 'cid' AND s.tema = 'sifc'), 0)::bigint AS sifc,
    COALESCE(SUM(s.valor) FILTER (WHERE s.tipo_coluna = 'cid' AND s.tema = 'sifg'), 0)::bigint AS sifg,
    COALESCE(SUM(s.valor) FILTER (WHERE s.tipo_coluna = 'cid' AND s.tema = 'src'),  0)::bigint AS src,
    COALESCE(SUM(s.valor) FILTER (WHERE s.tipo_coluna = 'cid' AND s.tema = 'tetn'), 0)::bigint AS tetn,
    COALESCE(SUM(s.valor) FILTER (WHERE s.tipo_coluna = 'cid' AND s.tema = 'toxc'), 0)::bigint AS toxc,
    -- Problema/Condicao Avaliada (lotes Lxxxx - S2 alinhado com Leticia)
    COALESCE(SUM(s.valor) FILTER (
        WHERE s.tipo_coluna = 'condicao'
          AND s.medida = 'Pré-natal'
    ), 0)::bigint AS condicao_pre_natal,
    COALESCE(SUM(s.valor) FILTER (
        WHERE s.tipo_coluna = 'condicao'
          AND s.medida IN ('Puerpério (até 42 dias)', 'Puerpério')
    ), 0)::bigint AS condicao_puerperio_ate_42_dias,
    COALESCE(SUM(s.valor) FILTER (
        WHERE s.tipo_coluna = 'condicao'
          AND s.medida = 'Puericultura'
    ), 0)::bigint AS condicao_puericultura,
    COALESCE(SUM(s.valor) FILTER (
        WHERE s.tipo_coluna = 'condicao'
          AND s.medida = 'Saúde sexual e reprodutiva'
    ), 0)::bigint AS condicao_saude_sexual_e_reprodutiva,
    COALESCE(SUM(s.valor) FILTER (
        WHERE s.tipo_coluna = 'condicao'
          AND s.medida IN ('Doenças transmissíveis - DST', 'Doenças transmissíveis -DST')
    ), 0)::bigint AS condicao_doencas_transmissiveis_dst,
    COALESCE(SUM(s.valor) FILTER (
        WHERE s.tipo_coluna = 'condicao'
          AND s.medida = 'Desnutrição'
    ), 0)::bigint AS condicao_desnutricao
FROM silver.sisab_valor s
JOIN silver.municipio m ON m.cod_municipio = s.cod_municipio
JOIN silver.uf u        ON u.cod_uf = m.cod_uf
GROUP BY s.cod_municipio, u.sigla, s.ano;

-- Painel anual por UF derivado de gold.sisab_municipio_ano, equivalente a
-- gold_sisab_uf_ano.parquet (etapa E3).
CREATE OR REPLACE VIEW gold.sisab_uf_ano AS
SELECT
    uf,
    ano,
    SUM(hepa)::bigint                                AS hepa,
    SUM(sifc)::bigint                                AS sifc,
    SUM(sifg)::bigint                                AS sifg,
    SUM(src)::bigint                                 AS src,
    SUM(tetn)::bigint                                AS tetn,
    SUM(toxc)::bigint                                AS toxc,
    SUM(condicao_pre_natal)::bigint                  AS condicao_pre_natal,
    SUM(condicao_puerperio_ate_42_dias)::bigint      AS condicao_puerperio_ate_42_dias,
    SUM(condicao_puericultura)::bigint               AS condicao_puericultura,
    SUM(condicao_saude_sexual_e_reprodutiva)::bigint AS condicao_saude_sexual_e_reprodutiva,
    SUM(condicao_doencas_transmissiveis_dst)::bigint AS condicao_doencas_transmissiveis_dst,
    SUM(condicao_desnutricao)::bigint                AS condicao_desnutricao
FROM gold.sisab_municipio_ano
GROUP BY uf, ano;

-- Conferencia: lista as tabelas e views do SISAB criadas
SELECT table_schema AS camada, table_name AS objeto, table_type AS tipo
FROM information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
  AND table_name LIKE 'sisab_%'
ORDER BY CASE table_schema WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END,
         table_name;
