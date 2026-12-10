-- =====================================================================
-- SOFIA - esquema do SISPRENATAL (PostgreSQL)
-- Camadas: bronze (ativa nesta semana) e silver (proposta comentada
--          para revisao apos EDA completa dos 944 arquivos .dbc em janeiro)
--
-- Fonte publica:
--   944 arquivos PN<UF><AA><MM>.dbc (fev/2012 a dez/2014, 27 UFs, 36 colunas)
--   Granularidade: 1 linha = 1 gestante atendida no mes (sem exames/condicoes).
--
-- Pre-requisitos:
--   * criar_tabelas_sofia_revisado.sql: controle.carga (id_carga),
--     silver.municipio (cod_municipio) e silver.uf (cod_uf).
--   * 00_ajustar_controle_carga.sql: libera 'SISPRENATAL' em controle.carga.fonte.
--
-- GOVERNANCA / LGPD (Constituicao P4):
--   * bronze.sisprenatal_raw preserva integralmente as 36 colunas originais
--     em registro JSONB, incluindo NU_CNS (cifrado), NU_NIS (aberto em ~6,5%
--     das linhas) e NU_NIS_REP. Manter acesso restrito a camada bronze.
--   * NU_CNS, NU_NIS e NU_NIS_REP NAO sobem em claro/original para a silver.
--   * Cuidado de encoding na carga da bronze: NU_CNS cifrado do DATASUS usa
--     bytes acima de 0x7A (incluindo faixa 0x80..0x84). Padronizar leitura
--     do DBF em latin-1/iso-8859-1 sem strip() em NU_CNS e tratar eventual
--     byte nulo (0x00), que o PostgreSQL rejeita em JSONB.
--
-- Comentarios sem acento de proposito (evita problema de codificacao).
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS bronze;

-- =====================================================================
-- 1. BRONZE (ativa - pronta para subir ao servidor nesta semana)
-- =====================================================================

-- Registro bruto linha a linha dos arquivos PN<UF><AA><MM>.dbc.
-- uf e competencia sao extraidas do nome do arquivo (e conferidas contra
-- CO_UF_IBGE / DT_ATEND na carga); todas as 36 colunas ficam em JSONB.
CREATE TABLE IF NOT EXISTS bronze.sisprenatal_raw (
    id_bronze      BIGINT   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_carga       BIGINT   NOT NULL REFERENCES controle.carga (id_carga),
    uf             CHAR(2)  NOT NULL CHECK (uf ~ '^[A-Z]{2}$'),
    competencia    CHAR(6)  NOT NULL CHECK (competencia ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),
    linha_arquivo  INTEGER  NOT NULL CHECK (linha_arquivo >= 1),
    registro       JSONB    NOT NULL,
    UNIQUE (id_carga, linha_arquivo)
);

CREATE INDEX IF NOT EXISTS idx_sisprenatal_raw_carga
    ON bronze.sisprenatal_raw (id_carga);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_raw_uf_competencia
    ON bronze.sisprenatal_raw (uf, competencia);

-- Conferencia: lista as tabelas do SISPRENATAL criadas
SELECT table_schema AS camada, table_name AS objeto, table_type AS tipo
FROM information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
  AND table_name LIKE 'sisprenatal_%'
ORDER BY CASE table_schema WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END,
         table_name;

-- =====================================================================
-- 2. SILVER - PROPOSTA PARA JANEIRO (COMENTADA - NAO EXECUTADA AGORA)
-- =====================================================================
-- Decisoes consolidadas em S3 (validadas contra mapeamento_sisprenatal.pdf,
-- apresentacao Uniao das Bases do D1 e amostra real PNAC1310.dbf):
--
--   1. Divisao em 2 tabelas (alinhada aos slides 12-14 da Uniao):
--      * silver.sisprenatal_gestacao        (1 linha por gestacao deduplicada)
--      * silver.sisprenatal_atendimento_mes (1 linha por registro mensal = 1:1 bronze)
--      Justificativa: CO_GESTANT veio zerado ('0') na amostra real, e quase
--      todos os atributos da gestante (idade, escolaridade, situacao familiar,
--      zona, historico obstetrico) variam por gestacao. A coluna tecnica
--      chave_gestante_hash permite agrupar gestacoes da mesma mulher sem
--      exigir uma terceira tabela nem expor NU_CNS.
--
--   2. Identificacao da gestacao e tratamento sem NU_CNS:
--      * Chave principal conceitual: NU_CNS cifrado + DT_DUM (convertidos em
--        chave_dedup_hash com sal do projeto; nunca armazenar NU_CNS bruto).
--      * Sem NU_CNS: manter a linha em silver.sisprenatal_atendimento_mes com
--        id_gestacao = NULL (e possui_cns = FALSE), preservando 100% das linhas
--        para agregacoes municipais sem inflar silver.sisprenatal_gestacao e
--        sem usar NU_NIS / NU_NIS_REP como fallback (LGPD P4).
--
--   3. Privacidade (LGPD P4):
--      * NU_CNS, NU_NIS e NU_NIS_REP permanecem exclusivamente na bronze.
--      * Na silver entram apenas hashes irreversiveis com sal e flags
--        booleanas de completude (possui_cns, possui_nis).
--
--   4. Pontos PENDENTES para a EDA completa dos 944 DBCs em janeiro:
--      * Medir % de linhas sem NU_CNS e sem DT_DUM, e estabilidade de DT_DUM
--        entre meses da mesma gestacao.
--      * Verificar se NU_GESTA (preenchido na amostra: 9049, 9041...) serve
--        como fallback quando DT_DUM faltar ou variar entre meses.
--      * Confirmar se CO_GESTANT e sempre '0' nos 944 arquivos (se sim,
--        remover da silver apos aprovacao em reuniao).
--      * Confirmar se QT_CONS / QT_CONSULT e acumulado da gestacao ate o mes
--        (como sugere a amostra com ST_GESTAC='F' e QT_CONS=6) para nao somar
--        entre meses na camada gold.
--      * Validar dominios nos .cnv de TAB_SISPRENATAL.zip (CO_TPO_GRA,
--        CO_ESC_GP, CO_RAC_GP, CO_ETN_GP, CO_STF_GP, ST_GESTAC, ST_*) e
--        montar tabelas de equivalencia com os dom_* do SINASC/SIM (codigos
--        no SISPRENATAL usam 2 digitos com zero a esquerda, ex.: '01', '99').
--      * Garantir que os 4 municipios pendentes do Slide 15 estejam em
--        silver.municipio antes da carga da silver.
--
--   5. Rastreabilidade das 36 colunas originais do DATASUS:
--      * Bronze apenas (3): NU_CNS, NU_NIS, NU_NIS_REP.
--      * silver.sisprenatal_gestacao (27 + cod_municipio_ubs/cod_uf de cadastro):
--        NU_ANO_GES, NU_GESTA, CO_GESTANT, CO_PAIS, NU_IDADE, DS_ZONA,
--        QT_AB_ECT, QT_AB_GER, QT_AB_MOL, QT_MOR_APS, QT_MOR_PS, QT_NSC_MOR,
--        QT_NSC_VIV, QT_PRT_CIR, QT_PRT_FOR, QT_PRT_VAG, ST_AUX_DSL,
--        ST_GRA_ANT, ST_GRA_PLA, DT_DUM, DT_DPP, CO_TPO_GRA, CO_ESC_GP,
--        CO_RAC_GP, CO_ETN_GP, CO_STF_GP, DT_INC.
--      * silver.sisprenatal_atendimento_mes (6):
--        DT_ATEND, CO_UF_IBGE, CO_MUN_UBS, QT_CONS + QT_CONSULT (consolidada
--        em qt_consultas), ST_GESTAC.
-- =====================================================================

/*
CREATE SCHEMA IF NOT EXISTS silver;

-- 1 linha por gestacao deduplicada (apenas registros com chave identificavel).
CREATE TABLE IF NOT EXISTS silver.sisprenatal_gestacao (
    id_gestacao           BIGINT   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_bronze_origem      BIGINT   NOT NULL REFERENCES bronze.sisprenatal_raw (id_bronze),
    chave_dedup_hash      CHAR(64) NOT NULL UNIQUE,   -- SHA-256 com sal (NU_CNS + DT_DUM ou fallback)
    chave_gestante_hash   CHAR(64) NOT NULL,          -- SHA-256 com sal (apenas NU_CNS; agrupa gestacoes da mesma mulher)
    metodo_identificacao  TEXT     NOT NULL
                          CHECK (metodo_identificacao IN ('cns_dum', 'cns_nu_gesta', 'cns_dt_inc')),
    possui_nis            BOOLEAN  NOT NULL DEFAULT FALSE,  -- auditoria de NU_NIS sem expor o valor

    -- Identificacao e datas da gestacao
    ano_gestacao          SMALLINT CHECK (ano_gestacao BETWEEN 2000 AND 2100),  -- NU_ANO_GES
    nu_gesta              VARCHAR(6),                 -- NU_GESTA (conferir papel na EDA)
    co_gestant            VARCHAR(12),                -- CO_GESTANT (zerado '0' na amostra PNAC1310; revisar na EDA)
    data_inclusao         DATE,                       -- DT_INC (AAAAMMDD)
    data_dum              DATE,                       -- DT_DUM (AAAAMMDD)
    data_dpp              DATE,                       -- DT_DPP (AAAAMMDD)

    -- Territorio de cadastro/predominante da UBS (NAO e municipio de residencia)
    cod_uf_ubs            SMALLINT REFERENCES silver.uf (cod_uf),               -- CO_UF_IBGE
    cod_municipio_ubs     CHAR(6)  REFERENCES silver.municipio (cod_municipio), -- CO_MUN_UBS

    -- Caracteristicas da gestacao atual
    tipo_gravidez         VARCHAR(10),                -- CO_TPO_GRA (PENDENTE: dominio .cnv)
    gravidez_anterior     CHAR(1),                    -- ST_GRA_ANT ('S'/'N'; validar dominio na EDA)
    gravidez_planejada    CHAR(1),                    -- ST_GRA_PLA ('S'/'N'; validar dominio na EDA)
    auxilio_deslocamento  CHAR(1),                    -- ST_AUX_DSL ('S'/'N'; validar dominio na EDA)

    -- Perfil sociodemografico da gestante naquela gestacao
    cod_pais              VARCHAR(3),                 -- CO_PAIS (ex.: '10' = Brasil)
    idade_gestante        SMALLINT CHECK (idade_gestante BETWEEN 0 AND 120),    -- NU_IDADE
    zona_residencia       TEXT,                       -- DS_ZONA (ex.: 'URBANA', 'RURAL')
    escolaridade          VARCHAR(2),                 -- CO_ESC_GP (PENDENTE: equivalencia com dom_escolaridade)
    raca_cor              VARCHAR(2),                 -- CO_RAC_GP (PENDENTE: equivalencia com dom_raca_cor)
    etnia_indigena        VARCHAR(4),                 -- CO_ETN_GP (esparsa)
    situacao_familiar     VARCHAR(2),                 -- CO_STF_GP (PENDENTE: equivalencia com dom_estado_civil)

    -- Historico obstetrico anterior (10 colunas)
    qt_aborto_ectopico    SMALLINT CHECK (qt_aborto_ectopico >= 0),             -- QT_AB_ECT
    qt_aborto_geral       SMALLINT CHECK (qt_aborto_geral >= 0),                -- QT_AB_GER
    qt_aborto_molar       SMALLINT CHECK (qt_aborto_molar >= 0),                -- QT_AB_MOL
    qt_morte_apos_1sem    SMALLINT CHECK (qt_morte_apos_1sem >= 0),             -- QT_MOR_APS
    qt_morte_1sem         SMALLINT CHECK (qt_morte_1sem >= 0),                  -- QT_MOR_PS
    qt_nascido_morto      SMALLINT CHECK (qt_nascido_morto >= 0),               -- QT_NSC_MOR
    qt_nascido_vivo       SMALLINT CHECK (qt_nascido_vivo >= 0),                -- QT_NSC_VIV
    qt_parto_cesareo      SMALLINT CHECK (qt_parto_cesareo >= 0),               -- QT_PRT_CIR
    qt_parto_forceps      SMALLINT CHECK (qt_parto_forceps >= 0),               -- QT_PRT_FOR
    qt_parto_vaginal      SMALLINT CHECK (qt_parto_vaginal >= 0)                -- QT_PRT_VAG
);

CREATE INDEX IF NOT EXISTS idx_sisprenatal_gest_bronze
    ON silver.sisprenatal_gestacao (id_bronze_origem);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_gest_gestante_hash
    ON silver.sisprenatal_gestacao (chave_gestante_hash);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_gest_mun_ano
    ON silver.sisprenatal_gestacao (cod_municipio_ubs, ano_gestacao);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_gest_dum
    ON silver.sisprenatal_gestacao (data_dum);

-- 1 linha por gestante atendida no mes (relacao 1:1 com bronze.sisprenatal_raw).
-- Mantem 100% dos registros, inclusive os sem NU_CNS (id_gestacao = NULL).
CREATE TABLE IF NOT EXISTS silver.sisprenatal_atendimento_mes (
    id_atendimento_mes  BIGINT   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_bronze           BIGINT   NOT NULL UNIQUE REFERENCES bronze.sisprenatal_raw (id_bronze),
    id_carga            BIGINT   NOT NULL REFERENCES controle.carga (id_carga),
    id_gestacao         BIGINT   REFERENCES silver.sisprenatal_gestacao (id_gestacao),
    possui_cns          BOOLEAN  NOT NULL,
    possui_nis          BOOLEAN  NOT NULL,
    competencia         CHAR(6)  NOT NULL CHECK (competencia ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),  -- DT_ATEND
    ano_atendimento     SMALLINT NOT NULL CHECK (ano_atendimento BETWEEN 2000 AND 2100),
    mes_atendimento     SMALLINT NOT NULL CHECK (mes_atendimento BETWEEN 1 AND 12),
    cod_uf_ubs          SMALLINT REFERENCES silver.uf (cod_uf),               -- CO_UF_IBGE
    cod_municipio_ubs   CHAR(6)  REFERENCES silver.municipio (cod_municipio), -- CO_MUN_UBS (UBS, NAO residencia)
    qt_consultas        SMALLINT CHECK (qt_consultas >= 0),                   -- consolida QT_CONS e QT_CONSULT
    situacao_gestacao   CHAR(1)                                               -- ST_GESTAC (ex.: 'A', 'F'; validar .cnv)
);

CREATE INDEX IF NOT EXISTS idx_sisprenatal_atend_carga
    ON silver.sisprenatal_atendimento_mes (id_carga);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_atend_gestacao
    ON silver.sisprenatal_atendimento_mes (id_gestacao);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_atend_mun_ano
    ON silver.sisprenatal_atendimento_mes (cod_municipio_ubs, ano_atendimento);
CREATE INDEX IF NOT EXISTS idx_sisprenatal_atend_competencia
    ON silver.sisprenatal_atendimento_mes (competencia);
-- PENDENTE (EDA janeiro): confirmar se a mesma gestacao pode aparecer em
-- duas UBSs ou UFs no mesmo mes; se puder, usar indice comum em vez de UNIQUE.
CREATE UNIQUE INDEX IF NOT EXISTS uq_sisprenatal_atend_gestacao_comp
    ON silver.sisprenatal_atendimento_mes (id_gestacao, competencia)
    WHERE id_gestacao IS NOT NULL;
*/
