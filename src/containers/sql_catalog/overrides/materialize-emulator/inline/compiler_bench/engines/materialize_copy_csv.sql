-- catalog-override: engine-only: Load the shared TPC-C seed with Materialize's native COPY protocol.
COPY {relation} FROM STDIN (FORMAT CSV)
