using System.Data.Common;
using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Server;

namespace ZachMatcham.Sink.Sample.Shared;

public sealed record InventoryItem(string Name, int Quantity);

public sealed record Quote(string Customer, decimal AgreedUnitPrice, int Quantity, Guid PriceVersion);

public sealed record ProductPriceVersion(
    Guid Id,
    Guid ProductId,
    decimal Price,
    string Currency,
    DateTimeOffset EffectiveFrom);

public sealed class DomainHandler(string type) : IServerOperationHandler
{
    public string AggregateType => type;

    public ValueTask<AggregateEnvelope> ApplyAsync(string scope, SinkOperation operation, AggregateEnvelope? current,
        DbConnection connection, DbTransaction transaction, CancellationToken ct = default)
    {
        if (operation.Kind != SinkOperationKind.Delete)
            try
            {
                var valid = type switch
                {
                    "Inventory" => JsonSerializer.Deserialize<InventoryItem>(operation.Payload.Span) is
                    { Name.Length: > 0, Quantity: >= 0 },
                    "Quote" => JsonSerializer.Deserialize<Quote>(operation.Payload.Span) is
                    {
                        Customer.Length: > 0, AgreedUnitPrice: >= 0, Quantity: > 0, PriceVersion: var id
                    } &&
                               id != Guid.Empty,
                    _ => false
                };
                if (!valid) throw new OperationRejectedException("invalid-domain-state");
            }
            catch (JsonException)
            {
                throw new OperationRejectedException("invalid-domain-payload");
            }

        // A quote retains its agreed price; current product prices never rewrite it.
        return ValueTask.FromResult(new AggregateEnvelope(operation.Aggregate, (current?.Version ?? 0) + 1,
            operation.PayloadSchemaVersion,
            operation.Kind == SinkOperationKind.Delete, operation.Payload, operation.RequiredBlobs));
    }
}

public sealed class DomainProjector(string type) : IAggregateProjector
{
    public string AggregateType => type;

    public async ValueTask ApplyAsync(AggregateEnvelope state, DbConnection connection, DbTransaction transaction,
        CancellationToken ct = default)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText =
            "CREATE TABLE IF NOT EXISTS app_records(type TEXT NOT NULL,id TEXT NOT NULL,payload BLOB NOT NULL,PRIMARY KEY(type,id))";
        await cmd.ExecuteNonQueryAsync(ct);
        cmd.CommandText = state.IsDeleted
            ? "DELETE FROM app_records WHERE type=@type AND id=@id"
            : "INSERT OR REPLACE INTO app_records VALUES(@type,@id,@payload)";
        foreach (var (name, value) in new (string, object)[]
                     { ("@type", type), ("@id", state.Aggregate.Id.ToString()), ("@payload", state.Payload.ToArray()) })
        {
            var p = cmd.CreateParameter();
            p.ParameterName = name;
            p.Value = value;
            cmd.Parameters.Add(p);
        }

        await cmd.ExecuteNonQueryAsync(ct);
    }
}