USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;
USE DATABASE CORPORATE_DB;
USE SCHEMA CONTROL_SCHEMA;

-- ==============================================================================
-- Stored Procedure 1: Upsert DAG Run into PIPELINE_RUN (with explicit COMMIT)
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.CONTROL_SCHEMA.SP_UPSERT_PIPELINE_RUN(
    P_DAG_ID            VARCHAR,
    P_DAG_RUN_ID        VARCHAR,
    P_PARENT_DAG_ID     VARCHAR,
    P_PARENT_DAG_RUN_ID VARCHAR,
    P_START_TIME        VARCHAR,
    P_END_TIME          VARCHAR,
    P_STATUS            VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    MERGE INTO CORPORATE_DB.CONTROL_SCHEMA.PIPELINE_RUN AS tgt
    USING (
        SELECT
            :P_DAG_ID                           AS dag_id,
            :P_DAG_RUN_ID                       AS dag_run_id,
            :P_PARENT_DAG_ID                    AS parent_dag_id,
            :P_PARENT_DAG_RUN_ID                AS parent_dag_run_id,
            TRY_TO_TIMESTAMP_TZ(:P_START_TIME)  AS start_time,
            TRY_TO_TIMESTAMP_TZ(:P_END_TIME)    AS end_time,
            :P_STATUS                           AS status
    ) AS src
    ON tgt.dag_id = src.dag_id AND tgt.dag_run_id = src.dag_run_id
    WHEN MATCHED THEN UPDATE SET
        tgt.parent_dag_id     = COALESCE(src.parent_dag_id, tgt.parent_dag_id),
        tgt.parent_dag_run_id = COALESCE(src.parent_dag_run_id, tgt.parent_dag_run_id),
        tgt.start_time        = COALESCE(tgt.start_time, src.start_time),
        tgt.end_time          = src.end_time,
        tgt.status            = src.status,
        tgt.updated_at        = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
        dag_id, dag_run_id, parent_dag_id, parent_dag_run_id, start_time, end_time, status
    ) VALUES (
        src.dag_id, src.dag_run_id, src.parent_dag_id, src.parent_dag_run_id,
        src.start_time, src.end_time, src.status
    );

    COMMIT;
    RETURN 'OK: ' || :P_DAG_ID || ' (' || :P_DAG_RUN_ID || ') -> ' || :P_STATUS;
END;
$$;

-- ==============================================================================
-- Stored Procedure 2: Upsert Task Run into PIPELINE_TASK_RUN (with explicit COMMIT)
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.CONTROL_SCHEMA.SP_UPSERT_PIPELINE_TASK_RUN(
    P_TASK_RUN_ID   VARCHAR,
    P_TASK_ID       VARCHAR,
    P_DAG_ID        VARCHAR,
    P_DAG_RUN_ID    VARCHAR,
    P_MAP_INDEX     INTEGER,
    P_TRY_NUMBER    INTEGER,
    P_START_TIME    VARCHAR,
    P_END_TIME      VARCHAR,
    P_STATUS        VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    MERGE INTO CORPORATE_DB.CONTROL_SCHEMA.PIPELINE_TASK_RUN AS tgt
    USING (
        SELECT
            :P_TASK_RUN_ID                      AS task_run_id,
            :P_TASK_ID                          AS task_id,
            :P_DAG_ID                           AS dag_id,
            :P_DAG_RUN_ID                       AS dag_run_id,
            :P_MAP_INDEX                        AS map_index,
            :P_TRY_NUMBER                       AS try_number,
            TRY_TO_TIMESTAMP_TZ(:P_START_TIME)  AS start_time,
            TRY_TO_TIMESTAMP_TZ(:P_END_TIME)    AS end_time,
            :P_STATUS                           AS status
    ) AS src
    ON tgt.task_run_id = src.task_run_id
    WHEN MATCHED THEN UPDATE SET
        tgt.try_number = src.try_number,
        tgt.start_time = COALESCE(tgt.start_time, src.start_time),
        tgt.end_time   = src.end_time,
        tgt.status     = src.status,
        tgt.updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
        task_run_id, task_id, dag_id, dag_run_id, map_index, try_number, start_time, end_time, status
    ) VALUES (
        src.task_run_id, src.task_id, src.dag_id, src.dag_run_id,
        src.map_index, src.try_number, src.start_time, src.end_time, src.status
    );

    COMMIT;
    RETURN 'OK: ' || :P_TASK_RUN_ID || ' -> ' || :P_STATUS;
END;
$$;
