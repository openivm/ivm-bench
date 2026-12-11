-- catalog-override: CedarDB reports local relation bytes through its PostgreSQL-compatible catalog.
SELECT n.nspname, c.relname, pg_total_relation_size(c.oid)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname IN ('tpcdi', 'bronze', 'silver', 'gold')
  AND c.relkind IN ('r', 'm')
