// Standalone compiler survey using the pinned DbspNet incremental circuit
// and the batch interpreter used by the upstream tests.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

public sealed record CompilerBenchDelta(JsonElement[] Values, long Weight);

public sealed record CompilerBenchRequest(
    string Operation,
    string? Name = null,
    string? Ddl = null,
    string[]? Schema = null,
    Dictionary<string, CompilerBenchDelta[]>? Changes = null,
    bool CapturePlan = false);

public sealed class CompilerBenchSession
{
    private readonly object _gate = new();
    private string[] _ddl = [];
    private Dictionary<string, Schema> _schemas = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ZSet<StructuralRow, Z64>> _rows = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ViewState> _views = new(StringComparer.Ordinal);

    private sealed record ViewState(LogicalPlan Plan, CompiledProgram Program, bool CapturePlan);

    public object Execute(CompilerBenchRequest request)
    {
        lock (_gate)
        {
            var name = request.Name ?? string.Empty;
            switch (request.Operation)
            {
                case "setup":
                    _ddl = request.Schema ?? throw new ArgumentException("No source schema");
                    _schemas = Resolve(_ddl, []).Tables.ToDictionary(table => table.TableName, table => table.Schema);
                    _views.Clear();
                    _rows.Clear();
                    foreach (var table in _schemas.Keys)
                    {
                        _rows[table] = ZSet<StructuralRow, Z64>.Empty;
                    }
                    Apply(request.Changes ?? throw new ArgumentException("No initial data"));
                    return new { status = "ready" };
                case "base":
                    _ = Resolve([.. _ddl, request.Ddl!], [name]);
                    return new { status = "bound" };
                case "create":
                    return Create(name, request.Ddl!, request.CapturePlan);
                case "changes":
                    Apply(request.Changes ?? throw new ArgumentException("No source changes"));
                    return new { status = "queued" };
                case "refresh":
                    var view = _views[name];
                    view.Program.Circuit.ProfileOperators = view.CapturePlan;
                    view.Program.Step();
                    return new { operators = view.Program.Circuit.CollectOperatorProfile() };
                case "verify":
                    return Verify(name);
                case "drop":
                    return new { dropped = _views.Remove(name) };
                default:
                    throw new ArgumentException($"Unknown compiler benchmark operation: {request.Operation}");
            }
        }
    }

    private static ResolvedProgram Resolve(string[] statements, HashSet<string> outputs) =>
        SqlProgram.Resolve(statements, outputs, numericStringCoercion: true,
                           nullCollation: NullCollation.Low, numericDialect: NumericDialect.Feldera);

    private static void Push(TableInput input, ZSet<StructuralRow, Z64> rows) =>
        input.Push(rows.Select(entry => (entry.Key.ToArray(), entry.Value.Value)));

    private object Create(string name, string ddl, bool capturePlan)
    {
        var resolved = Resolve([.. _ddl, ddl], [name]);
        var program = PlanToCircuit.CompileProgram(resolved.Tables, resolved.Views);
        var plan = resolved.Views.Single(view => view.ViewName == name).Query;
        foreach (var (table, input) in program.Inputs)
        {
            Push(input, _rows[table]);
        }
        program.Step();
        _views.Add(name, new ViewState(plan, program, capturePlan));
        return new { plan = capturePlan ? plan.ToString() : null };
    }

    private void Apply(Dictionary<string, CompilerBenchDelta[]> changes)
    {
        var staged = new Dictionary<string, (ZSet<StructuralRow, Z64> Delta, ZSet<StructuralRow, Z64> Next)>();
        foreach (var (table, deltas) in changes)
        {
            var schema = _schemas[table];
            var delta = new ZSetBuilder<StructuralRow, Z64>(deltas.Length);
            foreach (var entry in deltas)
            {
                if (entry.Values.Length != schema.Count)
                {
                    throw new ArgumentException($"Wrong row arity for {table}");
                }
                var values = entry.Values.Select((value, index) => Decode(value, schema[index].Type)).ToArray();
                delta.Add(new StructuralRow(BoundaryEncoder.Encode(schema, values)), new Z64(entry.Weight));
            }
            var rows = delta.Build();
            var next = _rows[table].Plus(rows);
            if (next.Any(entry => entry.Value.Value < 0))
            {
                throw new ArgumentException($"Change batch removed a row absent from {table}");
            }
            staged.Add(table, (rows, next));
        }
        foreach (var (table, (rows, next)) in staged)
        {
            _rows[table] = next;
            foreach (var view in _views.Values)
            {
                if (view.Program.Inputs.TryGetValue(table, out var input))
                {
                    Push(input, rows);
                }
            }
        }
    }

    private object Verify(string name)
    {
        var view = _views[name];
        var expected = BatchPlanEvaluator.Evaluate(view.Plan, new BatchEvalContext(_rows, []));
        var actual = view.Program.Outputs[name].CurrentView;
        var difference = Normalize(actual).Plus(Normalize(expected).Negate());
        return new { correct = difference.Count == 0, distinctDifferences = difference.Count };
    }

    private static ZSet<StructuralRow, Z64> Normalize(ZSet<StructuralRow, Z64> rows)
    {
        var normalized = new ZSetBuilder<StructuralRow, Z64>(rows.Count);
        foreach (var (row, weight) in rows)
        {
            var values = row.Select(value => value switch
            {
                double f => Math.Round(f, 10),
                float f => Math.Round((double)f, 10),
                _ => value,
            }).ToArray();
            normalized.Add(new StructuralRow(values), weight);
        }
        return normalized.Build();
    }

    private static object? Decode(JsonElement value, SqlType type)
    {
        if (value.ValueKind == JsonValueKind.Null)
        {
            return null;
        }
        return type switch
        {
            SqlIntegerType => value.GetInt32(),
            SqlBigintType => value.GetInt64(),
            SqlRealType => value.GetSingle(),
            SqlDoubleType => value.GetDouble(),
            SqlBooleanType => value.GetBoolean(),
            SqlVarcharType or SqlDecimalType => value.GetString(),
            SqlTimestampType => Timestamp.Parse(value.GetString()!),
            _ => throw new NotSupportedException($"No TPC-C wire type for {type.Name}"),
        };
    }
}
