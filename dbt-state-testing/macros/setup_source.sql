{# Run once: dbt run-operation setup_source. Do not modify the table afterwards. #}
{% macro setup_source() %}
  {% do run_query("create schema if not exists " ~ target.database ~ ".state_testing_raw") %}
  {% do run_query("create or replace table " ~ target.database ~ ".state_testing_raw.orders (id int, amount int, status varchar, region varchar)") %}
  {% do run_query("insert into " ~ target.database ~ ".state_testing_raw.orders values (1,100,'open','emea'),(2,200,'closed','amer'),(3,300,'open','apac')") %}
  {{ log("source table created", info=True) }}
{% endmacro %}
