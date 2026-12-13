-- Run this whole file in DBeaver on odoo_db. No DAG/Simulator/Odoo writes during expansion.
-- Doubles ONLY [2026-12-11 08:00, 11:00) UTC; keeps the 44 older rows.
-- Synthetic Bronze load test: existing order/product references and monetary fields are copied.
-- Execute as a script, not one selected statement. If any statement fails: ROLLBACK;
BEGIN;
SET LOCAL lock_timeout = '10s';
SET LOCAL statement_timeout = '30min';
LOCK TABLE public.sale_order_line IN SHARE ROW EXCLUSIVE MODE;
CREATE SCHEMA IF NOT EXISTS benchmark_admin;
CREATE TABLE IF NOT EXISTS benchmark_admin.source_expansions (
    label text PRIMARY KEY,
    source_table text NOT NULL,
    window_start_utc timestamp NOT NULL,
    window_end_utc timestamp NOT NULL,
    seed_min_id bigint NOT NULL,
    seed_max_id bigint NOT NULL,
    inserted_min_id bigint NOT NULL,
    inserted_max_id bigint NOT NULL,
    inserted_rows bigint NOT NULL,
    total_rows_before bigint NOT NULL,
    total_rows_after bigint NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
DO $expand$
DECLARE
    expected_seed constant bigint := 1590000;
    run_label constant text := 'sol_double_1590000_v1';
    window_start constant timestamp := TIMESTAMP '2026-12-11 08:00:00';
    window_end constant timestamp := TIMESTAMP '2026-12-11 11:00:00';
    seed_n bigint; seed_lo bigint; seed_hi bigint; total_before bigint; total_after bigint;
    table_hi bigint; sequence_name text; sequence_last bigint; sequence_called boolean;
    cols text; cursor_id bigint; copied_n bigint; next_cursor bigint;
    batch_lo bigint; batch_hi bigint; added bigint := 0; added_lo bigint; added_hi bigint;
BEGIN
    IF EXISTS (SELECT 1 FROM benchmark_admin.source_expansions WHERE label=run_label) THEN
        RAISE EXCEPTION 'This expansion already ran (%). Do not run twice.', run_label;
    END IF;
    SELECT COUNT(*), MAX(id) INTO total_before, table_hi FROM public.sale_order_line;
    SELECT COUNT(*), MIN(id), MAX(id) INTO seed_n, seed_lo, seed_hi
    FROM public.sale_order_line WHERE write_date >= window_start AND write_date < window_end;
    IF seed_n <> expected_seed THEN
        RAISE EXCEPTION 'Expected % seed rows, got %. Nothing inserted.', expected_seed, seed_n;
    END IF;
    sequence_name := pg_get_serial_sequence('public.sale_order_line', 'id');
    IF sequence_name IS NULL THEN RAISE EXCEPTION 'No ID sequence found'; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_sequence WHERE seqrelid=sequence_name::regclass AND seqincrement=1 AND NOT seqcycle) THEN
        RAISE EXCEPTION 'Expected non-cycling ID sequence with increment 1';
    END IF;
    EXECUTE format('SELECT last_value, is_called FROM %s', sequence_name::regclass)
    INTO sequence_last, sequence_called;
    IF sequence_last + (CASE WHEN sequence_called THEN 1 ELSE 0 END) <= table_hi THEN
        RAISE EXCEPTION 'ID sequence is behind MAX(id). Inspect before continuing.';
    END IF;
    IF sequence_last + expected_seed > 2147483647 THEN RAISE EXCEPTION 'Not enough int ID space'; END IF;
    SELECT string_agg(format('%I', attname), ', ' ORDER BY attnum) INTO cols
    FROM pg_attribute WHERE attrelid='public.sale_order_line'::regclass
      AND attnum>0 AND NOT attisdropped AND attname<>'id' AND attgenerated='' AND attidentity='';
    cursor_id := seed_lo - 1;
    LOOP
        EXECUTE format($q$
            WITH batch AS (
                SELECT id, %1$s FROM public.sale_order_line
                WHERE write_date >= $1 AND write_date < $2 AND id > $3 AND id <= $4
                ORDER BY id LIMIT 25000
            ), copied AS (
                INSERT INTO public.sale_order_line (%1$s) SELECT %1$s FROM batch RETURNING id
            )
            SELECT COUNT(*), MIN(id), MAX(id), (SELECT MAX(id) FROM batch) FROM copied
        $q$, cols)
        INTO copied_n, batch_lo, batch_hi, next_cursor
        USING window_start, window_end, cursor_id, seed_hi;
        EXIT WHEN copied_n=0;
        added := added + copied_n;
        added_lo := COALESCE(added_lo, batch_lo);
        added_hi := batch_hi;
        cursor_id := next_cursor;
    END LOOP;
    SELECT COUNT(*) INTO total_after FROM public.sale_order_line;
    IF added <> expected_seed OR total_after <> total_before + expected_seed THEN
        RAISE EXCEPTION 'Unexpected inserted/total count; transaction will roll back';
    END IF;
    SELECT COUNT(*) INTO seed_n FROM public.sale_order_line
    WHERE write_date >= window_start AND write_date < window_end;
    IF seed_n <> expected_seed * 2 THEN RAISE EXCEPTION 'Final window count mismatch'; END IF;
    INSERT INTO benchmark_admin.source_expansions (
        label,source_table,window_start_utc,window_end_utc,seed_min_id,seed_max_id,
        inserted_min_id,inserted_max_id,inserted_rows,total_rows_before,total_rows_after
    ) VALUES (run_label,'public.sale_order_line',window_start,window_end,seed_lo,seed_hi,
              added_lo,added_hi,added,total_before,total_after);
    RAISE NOTICE 'Inserted % rows. Window now %, whole table %.', added, seed_n, total_after;
END
$expand$;
COMMIT;
-- Update optimizer statistics after the committed data change.
ANALYZE public.sale_order_line;
SELECT * FROM benchmark_admin.source_expansions WHERE label='sol_double_1590000_v1';
SELECT date_trunc('hour',write_date) AS hour_utc,
       date_trunc('hour',write_date) + INTERVAL '7 hours' AS hour_vietnam,
       COUNT(*) AS rows
FROM public.sale_order_line GROUP BY 1,2 ORDER BY 1;