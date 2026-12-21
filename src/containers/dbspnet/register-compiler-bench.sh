#!/bin/sh
set -eu

# Hook into the pinned pipeline server so the same runtime handles both APIs.
temporary=$(mktemp)
trap 'rm -f "$temporary"' EXIT
awk '
    /^app.Run\(\);$/ {
        print "var compilerBench = new DbspNet.Sql.Compiler.CompilerBenchSession();"
        print "app.MapPost(\"/compiler-bench\", (DbspNet.Sql.Compiler.CompilerBenchRequest request) => Results.Ok(compilerBench.Execute(request)));"
        anchor++
    }
    { print }
    END { if (anchor != 1) exit 1 }
' "$1" > "$temporary"
cat "$temporary" > "$1"
