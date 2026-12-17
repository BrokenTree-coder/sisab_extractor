\set ON_ERROR_STOP on

-- ============================================================================
-- SOFIA - schemas, papeis, usuarios e privilegios padrao
--
-- Como executar (como superusuario, ex.: postgres):
--   Passar as 4 variaveis psql via -v (ADMIN_JEAN_PASSWORD, ADMIN_EDSON_PASSWORD,
--   CARGA_PASSWORD e API_PASSWORD), sem nunca gravar senhas no Git.
--
-- Boa pratica ao rodar qualquer DDL (criar_tabelas_*.sql, 00_ajustar_controle_carga.sql):
--   Sempre iniciar a sessao de migracao com:
--     SET ROLE sofia_admin;
--   Ou em linha unica no psql (mesma sessao):
--     psql -v ON_ERROR_STOP=1 -U admin_jean -d rede_sofia \
--          -c "SET ROLE sofia_admin;" \
--          -f database/fontes/criar_tabelas_sisab.sql
--   Assim todas as tabelas e views nascem com dono sofia_admin (permitindo
--   ALTER/DROP por qualquer membro de sofia_admin) e os DEFAULT PRIVILEGES
--   disparam corretamente.
--
-- Rede de seguranca:
--   A secao 6 replica os ALTER DEFAULT PRIVILEGES tambem para admin_jean,
--   admin_edson e o superusuario executor (current_user), evitando erro de
--   permissao caso algum DDL seja aplicado sem SET ROLE sofia_admin.
-- ============================================================================

-- ============================================================================
-- 1. EXTENSOES E SCHEMAS
-- ============================================================================
-- PostGIS criado aqui (como superusuario) para que admin_jean / admin_edson
-- (com SET ROLE sofia_admin) possam rodar criar_tabelas_sofia_revisado.sql
-- sem erro de privilegio ao passar por CREATE EXTENSION IF NOT EXISTS postgis.
CREATE EXTENSION IF NOT EXISTS postgis;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS controle;

-- ============================================================================
-- INJECAO DE VARIAVEIS NA SESSAO
-- Como o psql ignora variaveis dentro de blocos DO $$, salvamos
-- os valores na sessao do banco para resgata-los la dentro.
-- ============================================================================
SET session my.admin_jean_pass = :'ADMIN_JEAN_PASSWORD';
SET session my.admin_edson_pass = :'ADMIN_EDSON_PASSWORD';
SET session my.carga_pass = :'CARGA_PASSWORD';
SET session my.api_pass = :'API_PASSWORD';

-- ============================================================================
-- 2. PAPEL E USUARIOS: sofia_admin (Dono do banco / migracoes)
-- ============================================================================
DO $$
DECLARE
    v_admin_jean TEXT := current_setting('my.admin_jean_pass');
    v_admin_edson TEXT := current_setting('my.admin_edson_pass');
BEGIN
    -- Cria a role (NOLOGIN)
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sofia_admin') THEN
        CREATE ROLE sofia_admin NOLOGIN;
    END IF;

    -- Cria o primeiro administrador (usando SQL dinamico e %L para injetar a senha como literal)
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'admin_jean') THEN
        EXECUTE format('CREATE ROLE admin_jean WITH LOGIN PASSWORD %L', v_admin_jean);
    ELSE
        EXECUTE format('ALTER ROLE admin_jean WITH PASSWORD %L', v_admin_jean);
    END IF;

    -- Cria o segundo administrador
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'admin_edson') THEN
        EXECUTE format('CREATE ROLE admin_edson WITH LOGIN PASSWORD %L', v_admin_edson);
    ELSE
        EXECUTE format('ALTER ROLE admin_edson WITH PASSWORD %L', v_admin_edson);
    END IF;
END
$$;

-- Coloca os usuarios dentro do grupo administrador
GRANT sofia_admin TO admin_jean;
GRANT sofia_admin TO admin_edson;

-- Torna o grupo sofia_admin proprietario dos schemas e concede privilegios
-- (CREATE no banco evita erro em scripts com CREATE SCHEMA IF NOT EXISTS)
DO $$
BEGIN
    EXECUTE format('GRANT CREATE ON DATABASE %I TO sofia_admin', current_database());
END
$$;
ALTER SCHEMA bronze OWNER TO sofia_admin;
ALTER SCHEMA silver OWNER TO sofia_admin;
ALTER SCHEMA gold OWNER TO sofia_admin;
ALTER SCHEMA controle OWNER TO sofia_admin;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA bronze, silver, gold, controle TO sofia_admin;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA bronze, silver, gold, controle TO sofia_admin;

-- ============================================================================
-- 3. USUARIO: sofia_carga (Scripts de carga)
-- ============================================================================
DO $$
DECLARE
    v_carga TEXT := current_setting('my.carga_pass');
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sofia_carga') THEN
        EXECUTE format('CREATE ROLE sofia_carga WITH LOGIN PASSWORD %L', v_carga);
    ELSE
        EXECUTE format('ALTER ROLE sofia_carga WITH PASSWORD %L', v_carga);
    END IF;
END
$$;

GRANT USAGE ON SCHEMA bronze, silver, gold, controle TO sofia_carga;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bronze, silver, gold, controle TO sofia_carga;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bronze, silver, gold, controle TO sofia_carga;

-- ============================================================================
-- 4. USUARIO: sofia_api (Backend FastAPI)
-- ============================================================================
DO $$
DECLARE
    v_api TEXT := current_setting('my.api_pass');
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sofia_api') THEN
        EXECUTE format('CREATE ROLE sofia_api WITH LOGIN PASSWORD %L', v_api);
    ELSE
        EXECUTE format('ALTER ROLE sofia_api WITH PASSWORD %L', v_api);
    END IF;
END
$$;

GRANT USAGE ON SCHEMA silver, gold TO sofia_api;
GRANT SELECT ON ALL TABLES IN SCHEMA silver, gold TO sofia_api;

-- ============================================================================
-- 5. PAPEL: sofia_leitura (Role de consulta para pessoas fisicas)
-- ============================================================================
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sofia_leitura') THEN
        CREATE ROLE sofia_leitura NOLOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA silver, gold TO sofia_leitura;
GRANT SELECT ON ALL TABLES IN SCHEMA silver, gold TO sofia_leitura;

-- ============================================================================
-- 6. PRIVILEGIOS PADRAO PARA OBJETOS FUTUROS (sofia_admin + rede de seguranca)
-- ============================================================================
-- Aplica para sofia_admin (padrao esperado via SET ROLE sofia_admin;) e tambem
-- para admin_jean, admin_edson e o executor atual (ex.: postgres), garantindo
-- que tabelas/views novas nunca fiquem sem permissao para carga, API ou leitura.
DO $$
DECLARE
    v_role TEXT;
    v_roles TEXT[] := ARRAY['sofia_admin', 'admin_jean', 'admin_edson'];
BEGIN
    IF NOT (current_user = ANY(v_roles)) THEN
        v_roles := array_append(v_roles, current_user::text);
    END IF;

    FOREACH v_role IN ARRAY v_roles LOOP
        IF NOT pg_has_role(current_user, v_role, 'MEMBER') THEN
            RAISE NOTICE 'Ignorando ALTER DEFAULT PRIVILEGES FOR ROLE % (executor % nao e membro).',
                v_role, current_user;
            CONTINUE;
        END IF;

        IF v_role <> 'sofia_admin' THEN
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA bronze, silver, gold, controle GRANT ALL PRIVILEGES ON TABLES TO sofia_admin',
                v_role
            );
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA bronze, silver, gold, controle GRANT ALL PRIVILEGES ON SEQUENCES TO sofia_admin',
                v_role
            );
        END IF;

        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA bronze, silver, gold, controle GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sofia_carga',
            v_role
        );
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA bronze, silver, gold, controle GRANT USAGE, SELECT ON SEQUENCES TO sofia_carga',
            v_role
        );
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA silver, gold GRANT SELECT ON TABLES TO sofia_api',
            v_role
        );
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA silver, gold GRANT SELECT ON TABLES TO sofia_leitura',
            v_role
        );
    END LOOP;
END
$$;
