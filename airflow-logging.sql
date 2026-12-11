USE ROLE ACCOUNTADMIN;
USE WAREHOUSE DBT_WH;
USE DATABASE CORPORATE_DB;
USE SCHEMA CONTROL_SCHEMA;

-- ==============================================================================
-- Table 1: PIPELINE_RUN (Tracks Parent DAGs and Child DAGs)
-- ==============================================================================
CREATE OR REPLACE TABLE CORPORATE_DB.CONTROL_SCHEMA.PIPELINE_RUN (
    dag_id              VARCHAR(255)    NOT NULL, -- e.g., parent_orchestrator_daily, child_dag_bis
    dag_run_id          VARCHAR(255)    NOT NULL, -- e.g., scheduled__2026-11-15T00:00:00+00:00
    parent_dag_id       VARCHAR(255),             -- NULL for Parent DAGs; parent dag_id for Child DAGs
    parent_dag_run_id   VARCHAR(255),             -- NULL for Parent DAGs; parent dag_run_id for Child DAGs
    start_time          TIMESTAMP_TZ,
    end_time            TIMESTAMP_TZ,
    status              VARCHAR(50)     NOT NULL, -- SUCCESS, FAILED
    updated_at          TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_pipeline_run PRIMARY KEY (dag_id, dag_run_id)
);

-- ==============================================================================
-- Table 2: PIPELINE_TASK_RUN (Tracks Child DAG Tasks: run_<src>_adf, run_<src>_dbt)
-- ==============================================================================
CREATE OR REPLACE TABLE CORPORATE_DB.CONTROL_SCHEMA.PIPELINE_TASK_RUN (
    task_run_id         VARCHAR(512)    NOT NULL, -- Unique task execution key: <dag_run_id>__<task_id>[__<map_index>]
    task_id             VARCHAR(255)    NOT NULL, -- e.g., run_bis_adf, run_bis_dbt
    dag_id              VARCHAR(255)    NOT NULL, -- Owning Child DAG: e.g., child_dag_bis
    dag_run_id          VARCHAR(255)    NOT NULL, -- Links directly to PIPELINE_RUN.dag_run_id
    map_index           INTEGER         NOT NULL DEFAULT -1,
    try_number          INTEGER         NOT NULL DEFAULT 1,
    start_time          TIMESTAMP_TZ,
    end_time            TIMESTAMP_TZ,
    status              VARCHAR(50)     NOT NULL, -- SUCCESS, FAILED, SKIPPED
    updated_at          TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_pipeline_task_run PRIMARY KEY (task_run_id)
);
