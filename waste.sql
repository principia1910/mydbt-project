-- select * from corporate_db.control_schema.pipeline_task_run;
-- call CORPORATE_DB.CONTROL_SCHEMA.SP_UPSERT_PIPELINE_RUN(
-- 'test_dag', 'test_run1', NULL::VARCHAR, NULL::VARCHAR,
-- '2026-11-15T14:00:00+00:00', '2026-11-15T14:01:00+00:00', 'SUCCESS'
-- );


-- select * from CORPORATE_DB.CONTROL_SCHEMA.PIPELINE_RUN;
-- select * from CORPORATE_DB.CONTROL_SCHEMA.PIPELINE_TASK_RUN;
-- select * from CORPORATE_DB.CONTROL_SCHEMA.airflow_driver;

-- select * from CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER;

-- show dbt projects in account;

-- UPDATE CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER
-- SET EXECUTION_ID = SOURCE_NAME
-- WHERE TOOL_TYPE = 'DBT'
-- AND LEVEL_NUM = 1;


-- select * from CORPORATE_DB.OBSERVABILITY.AIRFLOW_DRIVER ;

select * from CORPORATE_DB.OBSERVABILITY.PIPELINE_RUN;
select * from CORPORATE_DB.OBSERVABILITY.PIPELINE_TASK_RUN;


select run_type, source_name, stage_order, stage_name, execution_id, execution_params from corporate_db.OBSERVABILITY.airflow_driver 
where run_type = 'daily'
and source_name = 'BIS'
and stage_order = 2;

update corporate_db.OBSERVABILITY.airflow_driver
set
execution_id = 'non_existent_test_model_fail',
execution_params = PARSE_JSON('["stg_bis_orders.sql", "stg_bis_customers.sql"]')
where run_type = 'daily'
and source_name = 'BIS'
and stage_order = 2;


select
TASK_RUN_ID,
STAGE_NAME,
STATUS,
START_TIME,
END_TIME,
DATEDIFF('second', start_time, end_time) as snowflake_duration_sec
from corporate_db.observability.pipeline_task_run
order by start_time desc
limit 10;


use role accountadmin;
alter account set timezone = 'Asia/Kolkata';
show parameters like '%timezone%' in account;