USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;
USE DATABASE CORPORATE_DB;
USE SCHEMA CONTROL_SCHEMA;

-- 1. Create the Metadata Driver Control Table
CREATE OR REPLACE TABLE CORPORATE_DB.CONTROL_SCHEMA.AIRFLOW_DAG_DRIVER (
    source_id            VARCHAR(50) PRIMARY KEY,  -- Unique source key (e.g., 'bis', 'sfdc', 'sap')
    source_name          VARCHAR(100),             -- Human-readable source description
    adf_pipeline_name    VARCHAR(255),             -- Exact Azure Data Factory pipeline name
    dbt_project_name     VARCHAR(255),             -- Exact Snowflake Native DBT PROJECT object name
    is_active            BOOLEAN DEFAULT TRUE,     -- Master kill-switch for the source
    
    -- Schedule Frequency Flags
    run_15min            BOOLEAN DEFAULT FALSE,
    run_30min            BOOLEAN DEFAULT FALSE,
    run_hourly           BOOLEAN DEFAULT FALSE,
    run_daily            BOOLEAN DEFAULT TRUE,
    run_weekly           BOOLEAN DEFAULT TRUE,
    run_adhoc            BOOLEAN DEFAULT TRUE
);

-- 2. Populate the Control Table with Your Tested Pipelines
INSERT INTO CORPORATE_DB.CONTROL_SCHEMA.AIRFLOW_DAG_DRIVER (
    source_id, 
    source_name, 
    adf_pipeline_name, 
    dbt_project_name, 
    is_active, 
    run_15min, 
    run_30min, 
    run_hourly, 
    run_daily, 
    run_weekly, 
    run_adhoc
)
VALUES 
    ('bis',  'Business Information System', 'pipe_bis_ingest',  'BIS',  TRUE, TRUE,  TRUE,  TRUE, TRUE, TRUE, TRUE),
    ('sfdc', 'Salesforce Core',             'pipe_sfdc_ingest', 'SFDC', TRUE, FALSE, FALSE, TRUE, TRUE, TRUE, TRUE),
    ('sap',  'SAP ERP Ledger',              'pipe_sap_ingest',  'SAP',  TRUE, TRUE,  FALSE, TRUE, TRUE, TRUE, TRUE);

-- 3. Verify the Driver Table Contents
SELECT * FROM CORPORATE_DB.CONTROL_SCHEMA.AIRFLOW_DAG_DRIVER;
