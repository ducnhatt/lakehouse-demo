{# Reusable dbt observability macros writing to iceberg.observability.pipeline_batch_metrics #}

{% macro _obs_exec(sql) %}
    {%- do adapter.execute(sql, auto_begin=false, fetch=false) -%}
{% endmacro %}


{% macro _ensure_pipeline_metrics_table(metrics_table='iceberg.observability.pipeline_batch_metrics') %}
    {%- set parts = metrics_table.split('.') -%}
    {%- if parts | length >= 2 -%}
        {%- set ns = parts[:-1] | join('.') -%}
        {%- do _obs_exec("CREATE NAMESPACE IF NOT EXISTS " ~ ns) -%}
    {%- endif -%}

    {%- set create_sql -%}
        CREATE TABLE IF NOT EXISTS {{ metrics_table }} (
            layer STRING,
            run_id STRING,
            target_table STRING,
            source_table STRING,
            _processing_time TIMESTAMP,
            batch_started_at TIMESTAMP,
            batch_finished_at TIMESTAMP,
            duration_seconds DOUBLE,
            rows_affected BIGINT,
            target_row_count BIGINT,
            batch_max_event_ts TIMESTAMP,
            table_max_event_ts TIMESTAMP,
            freshness_lag_seconds BIGINT,
            snapshot_id BIGINT
        ) USING iceberg
        PARTITIONED BY (layer, target_table, days(_processing_time))
        TBLPROPERTIES ('format-version' = '2')
    {%- endset -%}
    {%- do _obs_exec(create_sql) -%}
{% endmacro %}


{% macro _resolve_upstream_sources(layer, table_name) %}
    {%- set sources = [] -%}
    {%- for node in graph.nodes.values() -%}
        {%- if node.resource_type == 'model' and node.schema == layer and node.alias == table_name -%}
            {%- for dep_id in node.depends_on.nodes -%}
                {%- if dep_id in graph.sources -%}
                    {%- set src = graph.sources[dep_id] -%}
                    {%- do sources.append("iceberg." ~ src.schema ~ "." ~ src.identifier) -%}
                {%- elif dep_id in graph.nodes -%}
                    {%- set up = graph.nodes[dep_id] -%}
                    {%- do sources.append("iceberg." ~ up.schema ~ "." ~ up.alias) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(sources | join(', ')) }}
{% endmacro %}


{% macro record_dbt_batch_metrics(
    layer,
    table_name,
    run_id,
    processing_time,
    event_ts_column='write_date',
    source_table=none,
    started_at=none,
    duration_seconds=none,
    metrics_table='iceberg.observability.pipeline_batch_metrics'
) %}
    {%- if not execute -%}
        {{ return('') }}
    {%- endif -%}

    {%- do _ensure_pipeline_metrics_table(metrics_table) -%}

    {%- set full_table = "iceberg." ~ layer ~ "." ~ table_name -%}
    {%- set safe_run_id = (run_id | string) | replace("'", "''") -%}
    {%- set safe_processing_time = (processing_time | string) | replace("'", "''") -%}

    {%- set resolved_source = source_table if source_table is not none else _resolve_upstream_sources(layer, table_name) -%}
    {%- set source_sql = ("'" ~ (resolved_source | replace("'", "''")) ~ "'") if resolved_source else "CAST(NULL AS STRING)" -%}

    {%- if started_at is not none and (started_at | string | trim) != '' -%}
        {%- set safe_started_at = (started_at | string | trim) | replace("'", "''") -%}
        {%- set started_at_sql = "CAST('" ~ safe_started_at ~ "' AS TIMESTAMP)" -%}
    {%- else -%}
        {%- set started_at_sql = "CAST(NULL AS TIMESTAMP)" -%}
    {%- endif -%}

    {%- if duration_seconds is not none and (duration_seconds | string | trim) != '' -%}
        {%- set duration_sql = "CAST(" ~ (duration_seconds | float) ~ " AS DOUBLE)" -%}
    {%- else -%}
        {%- set duration_sql = "CAST(NULL AS DOUBLE)" -%}
    {%- endif -%}

    {# Inspect live table columns so Gold marts without write_date or _ingestion_run_id never fail #}
    {%- set target_rel = api.Relation.create(schema=layer, identifier=table_name) -%}
    {%- set col_names = adapter.get_columns_in_relation(target_rel) | map(attribute='name') | map('lower') | list -%}
    {%- set has_event_ts = event_ts_column and ((event_ts_column | lower) in col_names) -%}
    {%- set has_run_id_col = '_ingestion_run_id' in col_names -%}

    {%- if has_event_ts -%}
        {%- set table_max_expr = "CAST(MAX(`" ~ event_ts_column ~ "`) AS TIMESTAMP)" -%}
        {%- if has_run_id_col -%}
            {%- set batch_max_expr = "CAST(MAX(CASE WHEN _ingestion_run_id = '" ~ safe_run_id ~ "' THEN `" ~ event_ts_column ~ "` END) AS TIMESTAMP)" -%}
        {%- else -%}
            {%- set batch_max_expr = "CAST(NULL AS TIMESTAMP)" -%}
        {%- endif -%}
    {%- else -%}
        {%- set table_max_expr = "CAST(NULL AS TIMESTAMP)" -%}
        {%- set batch_max_expr = "CAST(NULL AS TIMESTAMP)" -%}
    {%- endif -%}

    {%- set insert_sql -%}
        INSERT INTO {{ metrics_table }}
        WITH latest_snap AS (
            SELECT
                snapshot_id,
                COALESCE(CAST(summary['added-records'] AS BIGINT), 0L) AS rows_affected,
                COALESCE(CAST(summary['total-records'] AS BIGINT), 0L) AS target_row_count
            FROM {{ full_table }}.snapshots
            ORDER BY committed_at DESC
            LIMIT 1
        ),
        table_stats AS (
            SELECT
                COUNT(1) AS fallback_row_count,
                {{ batch_max_expr }} AS batch_max_event_ts,
                {{ table_max_expr }} AS table_max_event_ts
            FROM {{ full_table }}
        ),
        now_ts AS (
            SELECT current_timestamp() AS finished_at
        )
        SELECT
            '{{ layer }}' AS layer,
            '{{ safe_run_id }}' AS run_id,
            '{{ full_table }}' AS target_table,
            {{ source_sql }} AS source_table,
            CAST('{{ safe_processing_time }}' AS TIMESTAMP) AS _processing_time,
            {{ started_at_sql }} AS batch_started_at,
            now_ts.finished_at AS batch_finished_at,
            {{ duration_sql }} AS duration_seconds,
            latest_snap.rows_affected AS rows_affected,
            COALESCE(latest_snap.target_row_count, table_stats.fallback_row_count) AS target_row_count,
            table_stats.batch_max_event_ts AS batch_max_event_ts,
            table_stats.table_max_event_ts AS table_max_event_ts,
            CASE
                WHEN table_stats.table_max_event_ts IS NOT NULL
                THEN GREATEST(
                    0L,
                    CAST(unix_timestamp(now_ts.finished_at) - unix_timestamp(table_stats.table_max_event_ts) AS BIGINT)
                )
                ELSE CAST(NULL AS BIGINT)
            END AS freshness_lag_seconds,
            latest_snap.snapshot_id AS snapshot_id
        FROM table_stats
        CROSS JOIN now_ts
        LEFT JOIN latest_snap ON 1 = 1
    {%- endset -%}

    {%- do _obs_exec(insert_sql) -%}
    {{ log("[OBS] Recorded " ~ layer ~ " metrics for " ~ full_table ~ " (run_id=" ~ run_id ~ ") in " ~ metrics_table, info=True) }}
{% endmacro %}
