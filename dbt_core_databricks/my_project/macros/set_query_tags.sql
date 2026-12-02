{% macro set_query_tags() -%}
  {%- if execute -%}
    {%- set model_name = model.name if model is defined and model is not none else 'ad_hoc' -%}
    {%- set materialization = model.config.materialized if model is defined and model is not none and model.config is defined else 'none' -%}

    {%- set sql -%}
      SET QUERY_TAGS['dbt_project'] = '{{ project_name | replace("'", "''") }}',
          QUERY_TAGS['dbt_target'] = '{{ target.name | replace("'", "''") }}',
          QUERY_TAGS['dbt_model'] = '{{ model_name | replace("'", "''") }}',
          QUERY_TAGS['dbt_materialized'] = '{{ materialization | replace("'", "''") }}',
          QUERY_TAGS['dbt_invocation_id'] = '{{ invocation_id | replace("'", "''") }}'
    {%- endset -%}

    {%- do run_query(sql) -%}
  {%- endif -%}
{%- endmacro %}

{% macro unset_query_tags() -%}
  {%- if execute -%}
    {%- set sql -%}
      SET QUERY_TAGS['dbt_project'] = UNSET,
          QUERY_TAGS['dbt_target'] = UNSET,
          QUERY_TAGS['dbt_model'] = UNSET,
          QUERY_TAGS['dbt_materialized'] = UNSET,
          QUERY_TAGS['dbt_invocation_id'] = UNSET
    {%- endset -%}

    {%- do run_query(sql) -%}
  {%- endif -%}
{%- endmacro %}