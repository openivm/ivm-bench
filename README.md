# IVMBench Paper — Overleaf project

Upload the ZIP as a new Overleaf project. Select `main.tex` as the main document
and pdfLaTeX as the compiler. The ZIP has no enclosing project directory.

- `main.tex`, `references.bib`: entry point and bibliography.
- `sections/`: manuscript sections included by `main.tex`.
- `figures/`: only figures used by the manuscript.
- `acmart.cls`, `ACM-Reference-Format.bst`: the existing local template files.

R scripts, CSVs, and measurement provenance live in `ila/openivm`, under `plots/`.
No raw logs, credentials, production queries, or production data belong here.

The augmented SF100 figures are preliminary, with all runtime points now based
on two measured repetitions, including Enzyme 35% recovered from GCI #592.
DuckDB/Spark OpenIVM runtime series use the completed two-run GCI #595 reruns;
other engines retain their earlier measurements as identified in the captions.
The mixed-DML panel uses GCI #595: two runs for seven engines, one for Enzyme
AUTO, and no completed Databricks FULL result. Missing runs are explicitly marked.
Figure 1 uses dbt invocation seconds for each dbt engine. The asterisk marks
Feldera, whose total engine time includes pipeline compilation. The four
DuckDB and Spark series use the same Azure runner and source batches.

| Series | SF100 run | Total dbt seconds |
| --- | --- | ---: |
| DuckDB | 46860068856, attempt 2 | 427.50 |
| DuckDB OpenIVM | 46911505694 | 279.56 |
| Spark | 46926834504 | 1059.39 |
| Spark OpenIVM | 46885433400 | 864.64 |

All 49 Spark OpenIVM models passed count/hash validation after each batch.
The remaining series use historical runs while their reruns are in progress.
Databricks FULL uses a mean of two complete runs. The vector Figure 1 PDF
and PNG preview are in `figures/`. Reproduction, timer definitions, and run
provenance are under `openivm/plots/`.
