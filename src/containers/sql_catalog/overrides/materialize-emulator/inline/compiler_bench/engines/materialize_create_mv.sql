-- catalog-override: engine-only: Materialize needs unique output names for native materialized views.
CREATE MATERIALIZED VIEW {mv_name} ({aliases}) AS {sql}
