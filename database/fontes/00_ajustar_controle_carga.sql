-- =====================================================================
-- SOFIA - ajuste em controle.carga para receber todas as fontes (A1)
--
-- Objetivo:
--   1. Incluir SINAN, SISAB, IBGE e SISPRENATAL no CHECK de controle.carga.fonte
--      (mantendo SINASC e SIM do modelo original).
--   2. Permitir ano nulo exclusivamente para a fonte IBGE:
--        CHECK (fonte = 'IBGE' OR ano IS NOT NULL)
--
-- Pre-requisito:
--   * Tabela controle.carga criada por criar_tabelas_sofia_revisado.sql.
--   * Executar como usuario com permissao de ALTER TABLE em controle.carga
--     (sofia_carga nao tem privilegio de DDL).
--   * Fazer backup do banco antes de aplicar (A2) e rodar com:
--       psql -v ON_ERROR_STOP=1 -f database/fontes/00_ajustar_controle_carga.sql
--
-- Idempotente: pode ser reexecutado com seguranca; roda em transacao unica.
-- Comentarios sem acento de proposito (evita problema de codificacao).
-- =====================================================================

BEGIN;

-- Remove qualquer CHECK anterior sobre a coluna fonte (nome automatico do
-- PostgreSQL ou nomes deste script em caso de reexecucao), preservando o
-- CHECK de status.
DO $$
DECLARE
    r RECORD;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = 'controle'
          AND table_name   = 'carga'
    ) THEN
        RAISE EXCEPTION 'Tabela controle.carga nao encontrada. Aplique o modelo principal antes.';
    END IF;

    FOR r IN
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_class t     ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = 'controle'
          AND t.relname = 'carga'
          AND c.contype = 'c'
          AND (
              c.conname IN ('chk_carga_fonte', 'chk_carga_ano_obrigatorio')
              OR pg_get_constraintdef(c.oid) ~ '\mfonte\M'
          )
    LOOP
        EXECUTE format(
            'ALTER TABLE controle.carga DROP CONSTRAINT %I',
            r.conname
        );
    END LOOP;
END $$;

-- Permite ano nulo (restrito ao IBGE pela constraint chk_carga_ano_obrigatorio)
ALTER TABLE controle.carga
    ALTER COLUMN ano DROP NOT NULL;

-- Novo CHECK de fontes aceitas no banco unificado
ALTER TABLE controle.carga
    ADD CONSTRAINT chk_carga_fonte
    CHECK (fonte IN ('SINASC', 'SIM', 'SINAN', 'SISAB', 'IBGE', 'SISPRENATAL'));

-- Exige ano preenchido para todas as fontes exceto IBGE
ALTER TABLE controle.carga
    ADD CONSTRAINT chk_carga_ano_obrigatorio
    CHECK (fonte = 'IBGE' OR ano IS NOT NULL);

COMMIT;

-- Conferencia (fica registrada no log de execucao A3)
SELECT column_name AS coluna, data_type AS tipo, is_nullable AS aceita_nulo
FROM information_schema.columns
WHERE table_schema = 'controle'
  AND table_name   = 'carga'
  AND column_name IN ('fonte', 'ano')
ORDER BY ordinal_position;

SELECT c.conname AS constraint_nome,
       pg_get_constraintdef(c.oid) AS definicao
FROM pg_constraint c
JOIN pg_class t     ON t.oid = c.conrelid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = 'controle'
  AND t.relname = 'carga'
  AND c.contype = 'c'
ORDER BY c.conname;
