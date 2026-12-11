CREATE OR REPLACE TABLE CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER (
    DRIVER_ID         NUMBER AUTOINCREMENT PRIMARY KEY,
    LEVEL_NUM         NUMBER NOT NULL,
    RUN_TYPE          VARCHAR(30) NOT NULL,
    SOURCE_NAME       VARCHAR(50) NOT NULL,
    STAGE_ORDER       NUMBER NOT NULL,
    STAGE_NAME        VARCHAR(100) NOT NULL,
    TOOL_TYPE         VARCHAR(30) NOT NULL,
    EXECUTION_ID      VARCHAR(200) NOT NULL,
    EXECUTION_PARAMS  VARIANT,
    IS_ACTIVE         BOOLEAN DEFAULT TRUE,
    CREATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

INSERT INTO CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER
    (LEVEL_NUM, RUN_TYPE, SOURCE_NAME, STAGE_ORDER, STAGE_NAME, TOOL_TYPE, EXECUTION_ID, EXECUTION_PARAMS)
SELECT
    t.lvl,
    f.run_type,
    t.src,
    t.ord,
    t.stg,
    t.tool,
    t.exec_id,
    TRY_PARSE_JSON(t.params)
FROM (
    VALUES ('daily', TRUE), ('weekly', TRUE), ('adhoc', TRUE), ('15min', FALSE), ('30min', FALSE), ('60min', FALSE)
) AS f(run_type, has_lvl2)
JOIN (
    VALUES
        (1, 'BIS',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_bis_ingest',  '["bis_orders.csv", "bis_customers.csv"]'),
        (1, 'BIS',     2, 'RZ - SZ DBT TASK',  'DBT', 'BIS',              '["stg_bis_orders.sql", "stg_bis_customers.sql"]'),
        (1, 'BIS',     3, 'SZ - CZ DBT TASK',  'DBT', 'BIS',              '["cur_bis_orders.sql", "cur_bis_customers.sql"]'),
        (1, 'SFDC',    1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sfdc_ingest', '["sfdc_accounts.csv", "sfdc_opportunities.csv"]'),
        (1, 'SFDC',    2, 'RZ - SZ DBT TASK',  'DBT', 'SFDC',             '["stg_sfdc_accounts.sql", "stg_sfdc_opportunities.sql"]'),
        (1, 'SFDC',    3, 'SZ - CZ DBT TASK',  'DBT', 'SFDC',             '["cur_sfdc_accounts.sql", "cur_sfdc_opportunities.sql"]'),
        (1, 'SAP',     1, 'SRC - RZ ADF TASK', 'ADF', 'pipe_sap_ingest',  '["sap_materials.csv", "sap_invoices.csv"]'),
        (1, 'SAP',     2, 'RZ - SZ DBT TASK',  'DBT', 'SAP',              '["stg_sap_materials.sql", "stg_sap_invoices.sql"]'),
        (1, 'SAP',     3, 'SZ - CZ DBT TASK',  'DBT', 'SAP',              '["cur_sap_materials.sql", "cur_sap_invoices.sql"]'),
        (2, 'CURATED', 1, 'CZ - DM DBT TASK',  'DBT', 'BIS',              '["cur_bis_orders.sql", "cur_bis_customers.sql"]')
) AS t(lvl, src, ord, stg, tool, exec_id, params)
    ON t.lvl = 1 OR (t.lvl = 2 AND f.has_lvl2);


select * from CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER;