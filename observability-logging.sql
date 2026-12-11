USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;

CREATE DATABASE IF NOT EXISTS CORPORATE_DB;
CREATE SCHEMA IF NOT EXISTS CORPORATE_DB.OBSERVABILITY;

-- Grant full access on DB, Schema, Tables, and Procedures
GRANT ALL PRIVILEGES ON DATABASE CORPORATE_DB TO ROLE ACCOUNTADMIN;
GRANT ALL PRIVILEGES ON SCHEMA CORPORATE_DB.OBSERVABILITY TO ROLE ACCOUNTADMIN;

-- ==============================================================================
-- 1. Create Tables: PIPELINE_RUN & PIPELINE_TASK_RUN
-- ==============================================================================
CREATE OR REPLACE TABLE CORPORATE_DB.OBSERVABILITY.PIPELINE_RUN
(
    PIPELINE_RUN_ID         VARCHAR NOT NULL,
    PARENT_PIPELINE_RUN_ID  VARCHAR,
    DAG_ID                  VARCHAR NOT NULL,
    RUN_TYPE                VARCHAR NOT NULL,
    SOURCE_NAME             VARCHAR,
    STATUS                  VARCHAR NOT NULL,
    START_TIME              TIMESTAMP_TZ NOT NULL,
    END_TIME                TIMESTAMP_TZ NOT NULL,

    PRIMARY KEY (PIPELINE_RUN_ID)
);

CREATE OR REPLACE TABLE CORPORATE_DB.OBSERVABILITY.PIPELINE_TASK_RUN
(
    TASK_RUN_ID             VARCHAR NOT NULL,
    PIPELINE_RUN_ID         VARCHAR NOT NULL,
    EXECUTION_ID            VARCHAR NOT NULL,
    STAGE_NAME              VARCHAR NOT NULL,
    STATUS                  VARCHAR NOT NULL,
    START_TIME              TIMESTAMP_TZ NOT NULL,
    END_TIME                TIMESTAMP_TZ NOT NULL,

    PRIMARY KEY (TASK_RUN_ID)
);

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA CORPORATE_DB.OBSERVABILITY TO ROLE ACCOUNTADMIN;

-- ==============================================================================
-- 2. Stored Procedure 1: SP_UPSERT_PIPELINE_RUN
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.OBSERVABILITY.SP_UPSERT_PIPELINE_RUN(
    P_PIPELINE_RUN_ID        VARCHAR,
    P_PARENT_PIPELINE_RUN_ID VARCHAR,
    P_DAG_ID                 VARCHAR,
    P_RUN_TYPE               VARCHAR,
    P_SOURCE_NAME            VARCHAR,
    P_STATUS                 VARCHAR,
    P_START_TIME             VARCHAR,
    P_END_TIME               VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_clean_source VARCHAR;
BEGIN
    v_clean_source := CASE
        WHEN :P_SOURCE_NAME IS NULL THEN NULL
        WHEN TRIM(:P_SOURCE_NAME) = '' THEN NULL
        WHEN UPPER(TRIM(:P_SOURCE_NAME)) IN ('CURATED', 'DATAMART') THEN NULL
        ELSE UPPER(TRIM(:P_SOURCE_NAME))
    END;

    MERGE INTO CORPORATE_DB.OBSERVABILITY.PIPELINE_RUN AS tgt
    USING (
        SELECT
            TRIM(:P_PIPELINE_RUN_ID)                                          AS pipeline_run_id,
            NULLIF(TRIM(:P_PARENT_PIPELINE_RUN_ID), '')                       AS parent_pipeline_run_id,
            TRIM(:P_DAG_ID)                                                   AS dag_id,
            LOWER(TRIM(:P_RUN_TYPE))                                          AS run_type,
            :v_clean_source                                                   AS source_name,
            UPPER(TRIM(:P_STATUS))                                            AS status,
            COALESCE(TRY_TO_TIMESTAMP_TZ(:P_START_TIME), CURRENT_TIMESTAMP()) AS start_time,
            COALESCE(TRY_TO_TIMESTAMP_TZ(:P_END_TIME),   CURRENT_TIMESTAMP()) AS end_time
    ) AS src
    ON tgt.PIPELINE_RUN_ID = src.pipeline_run_id
    WHEN MATCHED THEN UPDATE SET
        tgt.PARENT_PIPELINE_RUN_ID = COALESCE(src.parent_pipeline_run_id, tgt.PARENT_PIPELINE_RUN_ID),
        tgt.DAG_ID                 = src.dag_id,
        tgt.RUN_TYPE               = src.run_type,
        tgt.SOURCE_NAME            = src.source_name,
        tgt.STATUS                 = src.status,
        tgt.START_TIME             = LEAST(tgt.START_TIME, src.start_time),
        tgt.END_TIME               = src.end_time
    WHEN NOT MATCHED THEN INSERT (
        PIPELINE_RUN_ID, PARENT_PIPELINE_RUN_ID, DAG_ID, RUN_TYPE, SOURCE_NAME, STATUS, START_TIME, END_TIME
    ) VALUES (
        src.pipeline_run_id, src.parent_pipeline_run_id, src.dag_id, src.run_type,
        src.source_name, src.status, src.start_time, src.end_time
    );

    COMMIT;
    RETURN 'OK: PIPELINE_RUN -> ' || :P_PIPELINE_RUN_ID || ' (' || :P_STATUS || ')';
END;
$$;

-- ==============================================================================
-- 3. Stored Procedure 2: SP_UPSERT_PIPELINE_TASK_RUN
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.OBSERVABILITY.SP_UPSERT_PIPELINE_TASK_RUN(
    P_TASK_RUN_ID     VARCHAR,
    P_PIPELINE_RUN_ID VARCHAR,
    P_RUN_TYPE        VARCHAR,
    P_SOURCE_NAME     VARCHAR,
    P_STAGE_ORDER     INTEGER,
    P_STATUS          VARCHAR,
    P_START_TIME      VARCHAR,
    P_END_TIME        VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_level_num    INTEGER;
    v_lookup_src   VARCHAR;
    v_execution_id VARCHAR;
    v_stage_name   VARCHAR;
BEGIN
    IF (:P_SOURCE_NAME IS NULL OR UPPER(TRIM(:P_SOURCE_NAME)) IN ('', 'CURATED', 'DATAMART')) THEN
        v_level_num  := 2;
        v_lookup_src := 'CURATED';
    ELSE
        v_level_num  := 1;
        v_lookup_src := UPPER(TRIM(:P_SOURCE_NAME));
    END IF;

    SELECT
        EXECUTION_ID,
        STAGE_NAME
    INTO
        :v_execution_id,
        :v_stage_name
    FROM CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER
    WHERE LEVEL_NUM   = :v_level_num
      AND RUN_TYPE    = LOWER(TRIM(:P_RUN_TYPE))
      AND SOURCE_NAME = :v_lookup_src
      AND STAGE_ORDER = :P_STAGE_ORDER
    LIMIT 1;

    v_execution_id := COALESCE(:v_execution_id, 'UNKNOWN_EXECUTION');
    v_stage_name   := COALESCE(:v_stage_name,   'STAGE_' || :P_STAGE_ORDER::VARCHAR);

    MERGE INTO CORPORATE_DB.OBSERVABILITY.PIPELINE_TASK_RUN AS tgt
    USING (
        SELECT
            TRIM(:P_TASK_RUN_ID)                                              AS task_run_id,
            TRIM(:P_PIPELINE_RUN_ID)                                          AS pipeline_run_id,
            :v_execution_id                                                   AS execution_id,
            :v_stage_name                                                     AS stage_name,
            UPPER(TRIM(:P_STATUS))                                            AS status,
            COALESCE(TRY_TO_TIMESTAMP_TZ(:P_START_TIME), CURRENT_TIMESTAMP()) AS start_time,
            COALESCE(TRY_TO_TIMESTAMP_TZ(:P_END_TIME),   CURRENT_TIMESTAMP()) AS end_time
    ) AS src
    ON tgt.TASK_RUN_ID = src.task_run_id
    WHEN MATCHED THEN UPDATE SET
        tgt.PIPELINE_RUN_ID = src.pipeline_run_id,
        tgt.EXECUTION_ID    = src.execution_id,
        tgt.STAGE_NAME      = src.stage_name,
        tgt.STATUS          = src.status,
        tgt.START_TIME      = LEAST(tgt.START_TIME, src.start_time),
        tgt.END_TIME        = src.end_time
    WHEN NOT MATCHED THEN INSERT (
        TASK_RUN_ID, PIPELINE_RUN_ID, EXECUTION_ID, STAGE_NAME, STATUS, START_TIME, END_TIME
    ) VALUES (
        src.task_run_id, src.pipeline_run_id, src.execution_id, src.stage_name,
        src.status, src.start_time, src.end_time
    );

    COMMIT;
    RETURN 'OK: PIPELINE_TASK_RUN -> ' || :P_TASK_RUN_ID || ' [' || :v_stage_name || '] (' || :P_STATUS || ')';
END;
$$;

GRANT ALL PRIVILEGES ON ALL PROCEDURES IN SCHEMA CORPORATE_DB.OBSERVABILITY TO ROLE ACCOUNTADMIN;
