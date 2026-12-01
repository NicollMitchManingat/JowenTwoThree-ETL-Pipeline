-- Apply only to the independent warehouse after schema.sql, roles.sql and load.sql.
DO $security$
DECLARE
    api_role text;
    tab text;
BEGIN
    FOREACH api_role IN ARRAY ARRAY['anon', 'authenticated'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname=api_role) THEN
            EXECUTE format('REVOKE ALL ON SCHEMA dw_analytics FROM %I', api_role);
            EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA dw_analytics FROM %I', api_role);
            EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA dw_analytics FROM %I', api_role);
        END IF;
    END LOOP;
    FOREACH tab IN ARRAY ARRAY['dim_date', 'fact_sales_summary', 'fact_inventory_summary',
        'fact_traffic_summary', 'transformation_quarantine', 'transformation_run_log',
        'load_log', 'load_quarantine', 'load_batches'] LOOP
        EXECUTE format('ALTER TABLE dw_analytics.%I ENABLE ROW LEVEL SECURITY', tab);
        IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname='dw_analytics'
                       AND tablename=tab AND policyname='warehouse_writer_select') THEN
            EXECUTE format('CREATE POLICY warehouse_writer_select ON dw_analytics.%I FOR SELECT TO etl_warehouse_writer USING (true)', tab);
            EXECUTE format('CREATE POLICY warehouse_writer_insert ON dw_analytics.%I FOR INSERT TO etl_warehouse_writer WITH CHECK (true)', tab);
            EXECUTE format('CREATE POLICY warehouse_writer_update ON dw_analytics.%I FOR UPDATE TO etl_warehouse_writer USING (true) WITH CHECK (true)', tab);
        END IF;
        IF tab IN ('dim_date', 'fact_sales_summary', 'fact_inventory_summary', 'fact_traffic_summary')
           AND NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname='dw_analytics'
                           AND tablename=tab AND policyname='warehouse_reporting_select') THEN
            EXECUTE format('CREATE POLICY warehouse_reporting_select ON dw_analytics.%I FOR SELECT TO etl_reporting_reader USING (true)', tab);
        END IF;
        IF tab IN ('transformation_quarantine', 'transformation_run_log', 'load_log', 'load_quarantine')
           AND NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname='dw_analytics'
                           AND tablename=tab AND policyname='warehouse_maintenance_select') THEN
            EXECUTE format('CREATE POLICY warehouse_maintenance_select ON dw_analytics.%I FOR SELECT TO etl_warehouse_maintainer USING (true)', tab);
            EXECUTE format('CREATE POLICY warehouse_maintenance_delete ON dw_analytics.%I FOR DELETE TO etl_warehouse_maintainer USING (true)', tab);
        END IF;
    END LOOP;
END
$security$;
