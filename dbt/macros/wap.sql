{# Reusable Apache Iceberg Write-Audit-Publish (WAP) macros for any dbt layer (silver, gold, etc.). #}

{% macro _wap_exec(sql) %}
    {# Spark Thrift DDL/SET statements return no result set, so fetch=false avoids PyHive NoneType errors. #}
    {%- do adapter.execute(sql, auto_begin=false, fetch=false) -%}
{% endmacro %}


{% macro prepare_wap_branch() %}
    {%- set branch = var('wap_branch', '') | trim -%}
    {%- if execute and branch != '' -%}
        {%- if is_incremental() -%}
            {%- do _wap_exec("RESET spark.wap.branch") -%}
            {%- do _wap_exec("ALTER TABLE " ~ this ~ " SET TBLPROPERTIES ('write.wap.enabled' = 'true')") -%}
            {%- do _wap_exec("ALTER TABLE " ~ this ~ " CREATE OR REPLACE BRANCH `" ~ branch ~ "`") -%}
            {%- do _wap_exec("SET spark.wap.branch = " ~ branch) -%}
            {{ log("[WAP] Prepared branch '" ~ branch ~ "' on " ~ this, info=True) }}
        {%- else -%}
            {%- do _wap_exec("RESET spark.wap.branch") -%}
            {{ log("[WAP] Initial build for " ~ this ~ " (writing bootstrap snapshot to main)", info=True) }}
        {%- endif -%}
    {%- endif -%}
{% endmacro %}


{% macro bootstrap_wap_branch() %}
    {%- set branch = var('wap_branch', '') | trim -%}
    {%- if execute and branch != '' and not is_incremental() -%}
        {%- do _wap_exec("RESET spark.wap.branch") -%}
        {%- do _wap_exec("ALTER TABLE " ~ this ~ " SET TBLPROPERTIES ('write.wap.enabled' = 'true')") -%}
        {%- do _wap_exec("ALTER TABLE " ~ this ~ " CREATE OR REPLACE BRANCH `" ~ branch ~ "`") -%}
        {{ log("[WAP] Bootstrapped branch '" ~ branch ~ "' on newly created table " ~ this, info=True) }}
    {%- endif -%}
{% endmacro %}


{% macro publish_wap_branches(
    layer,
    branch='audit',
    tables=none,
    exclude_tags=['test'],
    run_id=none,
    processing_time=none,
    event_ts_column='write_date',
    model_timings=none
) %}
    {%- if not execute -%}
        {{ return('') }}
    {%- endif -%}

    {%- do _wap_exec("RESET spark.wap.branch") -%}

    {%- set target_tables = [] -%}
    {%- if tables is not none -%}
        {%- set target_tables = tables -%}
    {%- else -%}
        {%- for node in graph.nodes.values() -%}
            {%- if node.resource_type == 'model' and node.schema == layer -%}
                {%- set ns = namespace(excluded=false) -%}
                {%- for tag in exclude_tags -%}
                    {%- if tag in node.tags -%}
                        {%- set ns.excluded = true -%}
                    {%- endif -%}
                {%- endfor -%}
                {%- if not ns.excluded -%}
                    {%- do target_tables.append(node.alias) -%}
                {%- endif -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}

    {%- if target_tables | length == 0 -%}
        {{ exceptions.raise_compiler_error("[WAP] No target tables found to publish for layer '" ~ layer ~ "'") }}
    {%- endif -%}

    {%- for table_name in target_tables -%}
        {%- set full_table = "iceberg." ~ layer ~ "." ~ table_name -%}
        {%- set ref_table = layer ~ "." ~ table_name -%}
        {%- set check_sql -%}
            SELECT name
            FROM {{ full_table }}.refs
            WHERE type = 'BRANCH' AND name = '{{ branch }}'
        {%- endset -%}
        {%- set ref_result = run_query(check_sql) -%}
        {%- if ref_result | length > 0 -%}
            {%- do _wap_exec("CALL iceberg.system.fast_forward('" ~ ref_table ~ "', 'main', '" ~ branch ~ "')") -%}
            {%- do _wap_exec("ALTER TABLE " ~ full_table ~ " DROP BRANCH IF EXISTS `" ~ branch ~ "`") -%}
            {{ log("[WAP] Published " ~ full_table ~ " (fast-forwarded main -> " ~ branch ~ " and dropped branch)", info=True) }}
        {%- else -%}
            {{ log("[WAP] Branch '" ~ branch ~ "' not found on " ~ full_table ~ "; skipping fast-forward.", info=True) }}
        {%- endif -%}

        {%- if run_id and processing_time -%}
            {%- set timing = model_timings.get(table_name, {}) if model_timings is mapping else {} -%}
            {%- do record_dbt_batch_metrics(
                layer=layer,
                table_name=table_name,
                run_id=run_id,
                processing_time=processing_time,
                event_ts_column=event_ts_column,
                started_at=timing.get('started_at'),
                duration_seconds=timing.get('duration_seconds')
            ) -%}
        {%- endif -%}
    {%- endfor -%}
{% endmacro %}
