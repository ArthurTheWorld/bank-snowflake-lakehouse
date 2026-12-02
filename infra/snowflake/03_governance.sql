-- 03_governance.sql
-- Mascaramento dinâmico de dados pessoais (LGPD). Requer Snowflake
-- edição ENTERPRISE ou superior (masking policy não existe na Standard).
--
-- Quem tem BANK_TRANSFORMER (ou SYSADMIN) vê o valor real; qualquer outro
-- papel, como BANK_REPORTER, vê o dado generalizado ou pseudonimizado. As
-- políticas são aplicadas às colunas pelo dbt (post-hook), porque o dbt
-- recria tabelas e uma associação feita uma única vez se perderia.

USE ROLE SYSADMIN;
USE SCHEMA BANK_LAKEHOUSE.GOVERNANCE;

-- Data de nascimento: generalizada para 1º de janeiro do ano. Preserva
-- análises por faixa etária e geração, sem revelar o dia exato (que, junto
-- com distrito e sexo, tornaria o cliente reidentificável).
CREATE MASKING POLICY IF NOT EXISTS MASK_BIRTH_DATE AS (VAL DATE)
RETURNS DATE ->
    CASE
        WHEN IS_ROLE_IN_SESSION('BANK_TRANSFORMER') OR IS_ROLE_IN_SESSION('SYSADMIN') THEN VAL
        ELSE DATE_TRUNC('YEAR', VAL)
    END;

-- Número da conta da contraparte: hash determinístico (SHA-256). Continua
-- possível contar quantos pagamentos foram para a MESMA conta externa e
-- fazer JOIN, sem expor o número real.
CREATE MASKING POLICY IF NOT EXISTS MASK_ACCOUNT_REF AS (VAL VARCHAR)
RETURNS VARCHAR ->
    CASE
        WHEN IS_ROLE_IN_SESSION('BANK_TRANSFORMER') OR IS_ROLE_IN_SESSION('SYSADMIN') THEN VAL
        WHEN VAL IS NULL THEN NULL
        ELSE SHA2(VAL, 256)
    END;

-- O dbt (papel BANK_TRANSFORMER) precisa poder ANEXAR as políticas.
GRANT USAGE ON SCHEMA BANK_LAKEHOUSE.GOVERNANCE TO ROLE BANK_TRANSFORMER;
GRANT APPLY ON MASKING POLICY MASK_BIRTH_DATE TO ROLE BANK_TRANSFORMER;
GRANT APPLY ON MASKING POLICY MASK_ACCOUNT_REF TO ROLE BANK_TRANSFORMER;
