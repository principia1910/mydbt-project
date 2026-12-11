CREATE SCHEMA IF NOT EXISTS CORPORATE_DB.OBSERVABILITY;

-- ==============================================================================
-- 1. PIPELINE_RUN (DAG-Level Execution Audit)
-- ==============================================================================
CREATE OR REPLACE TABLE CORPORATE_DB.OBSERVABILITY.PIPELINE_RUN (
    PIPELINE_RUN_ID         VARCHAR NOT NULL,
    PARENT_PIPELINE_RUN_ID  VARCHAR,
    DAG_ID                  VARCHAR NOT NULL,
    RUN_TYPE                VARCHAR NOT NULL,
    SOURCE_NAME             VARCHAR,
    STATUS                  VARCHAR NOT NULL,
    START_TIME              TIMESTAMP_TZ NOT NULL,
    END_TIME                TIMESTAMP_TZ,
    PRIMARY KEY (PIPELINE_RUN_ID)
);

-- ==============================================================================
-- 2. PIPELINE_TASK_RUN (Task/Stage-Level Execution Audit)
-- ==============================================================================
CREATE OR REPLACE TABLE CORPORATE_DB.OBSERVABILITY.PIPELINE_TASK_RUN (
    TASK_RUN_ID      VARCHAR NOT NULL,
    PIPELINE_RUN_ID  VARCHAR NOT NULL,
    EXECUTION_ID     VARCHAR,
    STAGE_NAME       VARCHAR NOT NULL,
    STATUS           VARCHAR NOT NULL,
    START_TIME       TIMESTAMP_TZ NOT NULL,
    END_TIME         TIMESTAMP_TZ,
    ALERT_SENT_TS    TIMESTAMP_TZ,
    PRIMARY KEY (TASK_RUN_ID)
);

-- ==============================================================================
-- 3. SP_UPSERT_PIPELINE_RUN (Idempotent MERGE for DAG Lifecycle Transitions)
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.OBSERVABILITY.SP_UPSERT_PIPELINE_RUN(
    P_PIPELINE_RUN_ID        VARCHAR,
    P_PARENT_PIPELINE_RUN_ID VARCHAR,
    P_DAG_ID                 VARCHAR,
    P_RUN_TYPE               VARCHAR,
    P_SOURCE_NAME            VARCHAR,
    P_STATUS                 VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    MERGE INTO CORPORATE_DB.OBSERVABILITY.PIPELINE_RUN AS t
    USING (
        SELECT
            :P_PIPELINE_RUN_ID        AS PIPELINE_RUN_ID,
            :P_PARENT_PIPELINE_RUN_ID AS PARENT_PIPELINE_RUN_ID,
            :P_DAG_ID                 AS DAG_ID,
            :P_RUN_TYPE               AS RUN_TYPE,
            :P_SOURCE_NAME            AS SOURCE_NAME,
            UPPER(:P_STATUS)          AS STATUS,
            CURRENT_TIMESTAMP()       AS NOW_TS
    ) AS s
    ON t.PIPELINE_RUN_ID = s.PIPELINE_RUN_ID
    WHEN MATCHED THEN UPDATE SET
        t.PARENT_PIPELINE_RUN_ID = COALESCE(s.PARENT_PIPELINE_RUN_ID, t.PARENT_PIPELINE_RUN_ID),
        t.RUN_TYPE               = COALESCE(s.RUN_TYPE, t.RUN_TYPE),
        t.SOURCE_NAME            = COALESCE(s.SOURCE_NAME, t.SOURCE_NAME),
        t.STATUS                 = s.STATUS,
        t.START_TIME             = CASE WHEN s.STATUS = 'RUNNING' AND t.END_TIME IS NOT NULL THEN s.NOW_TS ELSE t.START_TIME END,
        t.END_TIME               = CASE WHEN s.STATUS IN ('SUCCESS', 'FAILED') THEN s.NOW_TS ELSE NULL END
    WHEN NOT MATCHED THEN INSERT (
        PIPELINE_RUN_ID, PARENT_PIPELINE_RUN_ID, DAG_ID, RUN_TYPE, SOURCE_NAME, STATUS, START_TIME, END_TIME
    ) VALUES (
        s.PIPELINE_RUN_ID,
        s.PARENT_PIPELINE_RUN_ID,
        s.DAG_ID,
        s.RUN_TYPE,
        s.SOURCE_NAME,
        s.STATUS,
        s.NOW_TS,
        CASE WHEN s.STATUS IN ('SUCCESS', 'FAILED') THEN s.NOW_TS ELSE NULL END
    );
    COMMIT;
    RETURN 'OK';
END;
$$;

-- ==============================================================================
-- 4. SP_UPSERT_PIPELINE_TASK_RUN (Idempotent MERGE + Alert Dispatch Signal)
-- ==============================================================================
CREATE OR REPLACE PROCEDURE CORPORATE_DB.OBSERVABILITY.SP_UPSERT_PIPELINE_TASK_RUN(
    P_TASK_RUN_ID     VARCHAR,
    P_PIPELINE_RUN_ID VARCHAR,
    P_EXECUTION_ID    VARCHAR,
    P_STAGE_NAME      VARCHAR,
    P_STATUS          VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    V_STATUS        VARCHAR DEFAULT UPPER(:P_STATUS);
    V_SHOULD_ALERT  BOOLEAN DEFAULT FALSE;
BEGIN
    MERGE INTO CORPORATE_DB.OBSERVABILITY.PIPELINE_TASK_RUN AS t
    USING (
        SELECT
            :P_TASK_RUN_ID            AS TASK_RUN_ID,
            :P_PIPELINE_RUN_ID        AS PIPELINE_RUN_ID,
            NULLIF(:P_EXECUTION_ID, '') AS EXECUTION_ID,
            :P_STAGE_NAME             AS STAGE_NAME,
            :V_STATUS                 AS STATUS,
            CURRENT_TIMESTAMP()       AS NOW_TS
    ) AS s
    ON t.TASK_RUN_ID = s.TASK_RUN_ID
    WHEN MATCHED THEN UPDATE SET
        t.EXECUTION_ID  = COALESCE(s.EXECUTION_ID, t.EXECUTION_ID),
        t.STAGE_NAME    = COALESCE(NULLIF(s.STAGE_NAME, ''), t.STAGE_NAME),
        t.STATUS        = s.STATUS,
        t.START_TIME    = CASE WHEN s.STATUS = 'RUNNING' AND t.END_TIME IS NOT NULL THEN s.NOW_TS ELSE t.START_TIME END,
        t.END_TIME      = CASE WHEN s.STATUS IN ('SUCCESS', 'FAILED', 'SKIPPED', 'UPSTREAM_FAILED') THEN s.NOW_TS ELSE NULL END,
        t.ALERT_SENT_TS = CASE WHEN s.STATUS = 'RUNNING' THEN NULL ELSE t.ALERT_SENT_TS END
    WHEN NOT MATCHED THEN INSERT (
        TASK_RUN_ID, PIPELINE_RUN_ID, EXECUTION_ID, STAGE_NAME, STATUS, START_TIME, END_TIME, ALERT_SENT_TS
    ) VALUES (
        s.TASK_RUN_ID,
        s.PIPELINE_RUN_ID,
        s.EXECUTION_ID,
        s.STAGE_NAME,
        s.STATUS,
        s.NOW_TS,
        CASE WHEN s.STATUS IN ('SUCCESS', 'FAILED', 'SKIPPED', 'UPSTREAM_FAILED') THEN s.NOW_TS ELSE NULL END,
        NULL
    );

    IF (:V_STATUS = 'FAILED') THEN
        SELECT (ALERT_SENT_TS IS NULL)
          INTO :V_SHOULD_ALERT
          FROM CORPORATE_DB.OBSERVABILITY.PIPELINE_TASK_RUN
         WHERE TASK_RUN_ID = :P_TASK_RUN_ID;
    END IF;

    COMMIT;

    IF (:V_SHOULD_ALERT) THEN
        RETURN 'SEND_ALERT';
    END IF;
    RETURN 'OK';
END;
$$;
