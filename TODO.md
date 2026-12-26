> Since diagrams are pre-generated, need to make these changes

### Figure 1

Comments:

* Fabric team might raise eyebrows if their name is called out here directly without direct involvement of their tuning, best not to do it. If we want to test on distributed Spark, a simple docker compose will do.

* Also, "Fabric" is ambiguous because the product includes many different ETL engines, but we're only benchmarking "Fabric Spark". So being specific here would be good - e.g. `Spark-Fabric-4.1`

* How come Feldera "Refresh 1" is slow but "Refresh 2" is not?

* The numbers suck for all systems lol, it makes it seem like IVM is useless. Does this include all the UPDATEs/DELETEs etc? If yes, perhaps there should be multiple diagrams, one is APPEND-only, and so on?

> Since this figure is probably what the lazy reader will look at - AKA the "money shot" - it'd be best to make it showcase where each system's IVM shines and falls apart

Changes:

* `Spark` -> `Spark-OSS-4.1` (`Spark-Runtime-Version`)
* Consistent `OpenIVM` prefixing e.g. `Foo-OpenIVM` not `OpenIVM-Foo`
* Databricks -> `Spark-Managed A-4.1`
* Fabric -> `Spark-Managed B-4.1`

### Figure 13

Comments:

* Fabric OpenIVM is missing