USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;
USE DATABASE CORPORATE_DB;
USE SCHEMA CONTROL_SCHEMA;

-- 1. Create the Driver Table
CREATE OR REPLACE TABLE CORPORATE_DB.CONTROL_SCHEMA.AIRFLOW_DRIVER (
    src_name            VARCHAR(50)     NOT NULL,
    load_freq           VARCHAR(20)     NOT NULL, -- '15min', '30min', '1hour', 'daily', 'weekly', 'adhoc'
    adf_pipe_name       VARCHAR(255)    NOT NULL,
    adf_file_list       ARRAY           NOT NULL,
    dbt_project_name    VARCHAR(255)    NOT NULL,
    dbt_models_list     ARRAY           NOT NULL,
    is_active           BOOLEAN         DEFAULT TRUE,
    updated_at          TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_airflow_driver PRIMARY KEY (src_name, load_freq)
);

-- 2. Seed All 18 Rows (3 Sources x 6 Frequencies)
INSERT INTO CORPORATE_DB.CONTROL_SCHEMA.AIRFLOW_DRIVER 
    (src_name, load_freq, adf_pipe_name, adf_file_list, dbt_project_name, dbt_models_list)
WITH sources AS (
    SELECT 'BIS'  AS src_name, 'pipe_bis_ingest'  AS adf_pipe, 'BIS'  AS dbt_proj,
           ARRAY_CONSTRUCT('stg_bis_orders.sql', 'int_bis_transactions.sql') AS intra_day_models,
           ARRAY_CONSTRUCT('stg_bis_orders.sql', 'int_bis_transactions.sql', 'fct_bis_sales.sql') AS full_models
    UNION ALL
    SELECT 'SFDC' AS src_name, 'pipe_sfdc_ingest' AS adf_pipe, 'SFDC' AS dbt_proj,
           ARRAY_CONSTRUCT('stg_sfdc_accounts.sql', 'int_sfdc_customers.sql') AS intra_day_models,
           ARRAY_CONSTRUCT('stg_sfdc_accounts.sql', 'int_sfdc_customers.sql', 'dim_sfdc_customers.sql') AS full_models
    UNION ALL
    SELECT 'SAP'  AS src_name, 'pipe_sap_ingest'  AS adf_pipe, 'SAP'  AS dbt_proj,
           ARRAY_CONSTRUCT('stg_sap_ledger.sql', 'int_sap_balances.sql') AS intra_day_models,
           ARRAY_CONSTRUCT('stg_sap_ledger.sql', 'int_sap_balances.sql', 'fct_sap_financials.sql') AS full_models
),
frequencies AS (
    SELECT '15min'  AS load_freq, ARRAY_CONSTRUCT('sample_data.csv', 'sample_data.csv') AS files, 'INTRA' AS model_tier UNION ALL
    SELECT '30min'  AS load_freq, ARRAY_CONSTRUCT('sample_data.csv', 'sample_data.csv') AS files, 'INTRA' AS model_tier UNION ALL
    SELECT '1hour'  AS load_freq, ARRAY_CONSTRUCT('sample_data.csv', 'sample_data.csv') AS files, 'INTRA' AS model_tier UNION ALL
    SELECT 'daily'  AS load_freq, ARRAY_CONSTRUCT('sample_data.csv')                    AS files, 'FULL'  AS model_tier UNION ALL
    SELECT 'weekly' AS load_freq, ARRAY_CONSTRUCT('sample_data.csv')                    AS files, 'FULL'  AS model_tier UNION ALL
    SELECT 'adhoc'  AS load_freq, ARRAY_CONSTRUCT('sample_data.csv')                    AS files, 'FULL'  AS model_tier
)
SELECT 
    s.src_name,
    f.load_freq,
    s.adf_pipe,
    f.files,
    s.dbt_proj,
    CASE WHEN f.model_tier = 'INTRA' THEN s.intra_day_models ELSE s.full_models END
FROM sources s
CROSS JOIN frequencies f
ORDER BY s.src_name, f.load_freq;
