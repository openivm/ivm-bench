-- catalog-override: engine-only: Generate the exact signed input bag differences for the circuit.
SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right}
