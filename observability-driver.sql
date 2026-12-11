USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;
USE DATABASE CORPORATE_DB;

CREATE SCHEMA IF NOT EXISTS CORPORATE_DB.OBSERVABILITY;
USE SCHEMA OBSERVABILITY;

-- ==============================================================================
-- 1. Normalized Driver Table: CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER
-- ==============================================================================
CREATE OR REPLACE TABLE CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER (
    DRIVER_ID           INTEGER AUTOINCREMENT PRIMARY KEY,
    LEVEL_NUM           INTEGER         NOT NULL, -- 1 = Parallel Source Pipelines, 2 = Downstream Data Mart
    RUN_TYPE            VARCHAR(50)     NOT NULL, -- daily, weekly, 15min, 30min, 60min, adhoc
    SOURCE_NAME         VARCHAR(100)    NOT NULL, -- BIS, SFDC, SAP (or CURATED for Level 2)
    STAGE_ORDER         INTEGER         NOT NULL, -- 1, 2, 3 (enforces strict sequential execution)
    STAGE_NAME          VARCHAR(100)    NOT NULL, -- 'SRC - RZ ADF TASK', 'RZ - SZ DBT TASK', 'SZ - CZ DBT TASK', 'CZ - DM DBT TASK'
    TOOL_TYPE           VARCHAR(20)     NOT NULL, -- 'ADF' or 'DBT'
    EXECUTION_ID        VARCHAR(255)    NOT NULL, -- ADF pipeline name or Snowflake dbt project name
    EXECUTION_PARAMS    VARIANT         NOT NULL, -- JSON array: file list for ADF, model list for dbt
    IS_ACTIVE           BOOLEAN         NOT NULL DEFAULT TRUE,
    UPDATED_AT          TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP(),

    CONSTRAINT CK_DRIVER_LEVEL CHECK (LEVEL_NUM IN (1, 2)),
    CONSTRAINT CK_DRIVER_TOOL  CHECK (TOOL_TYPE IN ('ADF', 'DBT')),
    CONSTRAINT UQ_DRIVER_STAGE UNIQUE (LEVEL_NUM, RUN_TYPE, SOURCE_NAME, STAGE_ORDER)
);

-- ==============================================================================
-- 2. Populate Sample Entries Across All 6 RUN_TYPE Frequencies & Both Levels
-- ==============================================================================
INSERT INTO CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER
    (LEVEL_NUM, RUN_TYPE, SOURCE_NAME, STAGE_ORDER, STAGE_NAME, TOOL_TYPE, EXECUTION_ID, EXECUTION_PARAMS, IS_ACTIVE)
SELECT
    LEVEL_NUM, RUN_TYPE, SOURCE_NAME, STAGE_ORDER, STAGE_NAME, TOOL_TYPE, EXECUTION_ID, PARSE_JSON(PARAMS_JSON), IS_ACTIVE
FROM VALUES
    -- DAILY: Level 1 (BIS, SFDC, SAP) + Level 2 (CURATED -> Data Mart)
    (1, 'daily',  'BIS',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_bis_ingest',  '["sample_data.csv"]',                   TRUE),
    (1, 'daily',  'BIS',     2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),
    (1, 'daily',  'BIS',     3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),

    (1, 'daily',  'SFDC',    1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sfdc_ingest', '["accounts.csv", "opportunities.csv"]', TRUE),
    (1, 'daily',  'SFDC',    2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),
    (1, 'daily',  'SFDC',    3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),

    (1, 'daily',  'SAP',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sap_ingest',  '["sap_gl_extract.csv"]',                TRUE),
    (1, 'daily',  'SAP',     2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_sap_project',  '["stg_sap_ledger.sql"]',                TRUE),
    (1, 'daily',  'SAP',     3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_sap_project',  '["stg_sap_ledger.sql"]',                TRUE),

    (2, 'daily',  'CURATED', 1, 'CZ - DM DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),

    -- WEEKLY: Level 1 (BIS) + Level 2 (CURATED -> Data Mart)
    (1, 'weekly', 'BIS',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_bis_ingest',  '["sample_data.csv"]',                   TRUE),
    (1, 'weekly', 'BIS',     2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),
    (1, 'weekly', 'BIS',     3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),

    (2, 'weekly', 'CURATED', 1, 'CZ - DM DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),

    -- ADHOC: Level 1 (BIS, SFDC) + Level 2 (CURATED -> Data Mart)
    (1, 'adhoc',  'BIS',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_bis_ingest',  '["sample_data.csv"]',                   TRUE),
    (1, 'adhoc',  'BIS',     2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),
    (1, 'adhoc',  'BIS',     3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),

    (1, 'adhoc',  'SFDC',    1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sfdc_ingest', '["accounts.csv", "opportunities.csv"]', TRUE),
    (1, 'adhoc',  'SFDC',    2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),
    (1, 'adhoc',  'SFDC',    3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),

    (2, 'adhoc',  'CURATED', 1, 'CZ - DM DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),

    -- MICRO-BATCHES (15min, 30min, 60min): Level 1 ONLY (No Level 2 Data Mart rows)
    (1, '15min',  'BIS',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_bis_ingest',  '["sample_data.csv"]',                   TRUE),
    (1, '15min',  'BIS',     2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),
    (1, '15min',  'BIS',     3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_bis_project',  '["stg_bis_orders.sql"]',                TRUE),

    (1, '30min',  'SFDC',    1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sfdc_ingest', '["accounts.csv"]',                      TRUE),
    (1, '30min',  'SFDC',    2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),
    (1, '30min',  'SFDC',    3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_sfdc_project', '["stg_sfdc_accounts.sql"]',             TRUE),

    (1, '60min',  'SAP',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sap_ingest',  '["sap_gl_extract.csv"]',                TRUE),
    (1, '60min',  'SAP',     2, 'RZ - SZ DBT TASK',  'DBT', 'dbt_sap_project',  '["stg_sap_ledger.sql"]',                TRUE),
    (1, '60min',  'SAP',     3, 'SZ - CZ DBT TASK',  'DBT', 'dbt_sap_project',  '["stg_sap_ledger.sql"]',                TRUE)
AS V(LEVEL_NUM, RUN_TYPE, SOURCE_NAME, STAGE_ORDER, STAGE_NAME, TOOL_TYPE, EXECUTION_ID, PARAMS_JSON, IS_ACTIVE);


USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;
USE DATABASE CORPORATE_DB;
USE SCHEMA OBSERVABILITY;

-- ==============================================================================
-- Stored Procedure: Fetch Active Driver Configuration for a Given RUN_TYPE
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.OBSERVABILITY.SP_GET_DRIVER_CONFIG(
    P_RUN_TYPE VARCHAR
)
RETURNS TABLE (
    LEVEL_NUM        INTEGER,
    RUN_TYPE         VARCHAR,
    SOURCE_NAME      VARCHAR,
    STAGE_ORDER      INTEGER,
    STAGE_NAME       VARCHAR,
    TOOL_TYPE        VARCHAR,
    EXECUTION_ID     VARCHAR,
    EXECUTION_PARAMS VARCHAR
)
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    res RESULTSET;
BEGIN
    res := (
        SELECT
            LEVEL_NUM,
            LOWER(TRIM(RUN_TYPE))           AS RUN_TYPE,
            UPPER(TRIM(SOURCE_NAME))        AS SOURCE_NAME,
            STAGE_ORDER,
            TRIM(STAGE_NAME)                AS STAGE_NAME,
            UPPER(TRIM(TOOL_TYPE))          AS TOOL_TYPE,
            TRIM(EXECUTION_ID)              AS EXECUTION_ID,
            TO_JSON(EXECUTION_PARAMS)::VARCHAR AS EXECUTION_PARAMS
        FROM CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER
        WHERE LOWER(TRIM(RUN_TYPE)) = LOWER(TRIM(:P_RUN_TYPE))
          AND IS_ACTIVE = TRUE
        ORDER BY
            LEVEL_NUM ASC,
            SOURCE_NAME ASC,
            STAGE_ORDER ASC
    );

    RETURN TABLE(res);
END;
$$;

-- ==============================================================================
-- Quick Verification Test in Snowflake Worksheet
-- ==============================================================================
CALL CORPORATE_DB.OBSERVABILITY.SP_GET_DRIVER_CONFIG('daily');
CALL CORPORATE_DB.OBSERVABILITY.SP_GET_DRIVER_CONFIG('15min');
