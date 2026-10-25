using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Algorithms;

public static class DependencySorter
{
    public static IReadOnlyList<SinkOperation> Sort(IReadOnlyList<SinkOperation> operations)
    {
        var byId = operations.ToDictionary(o => o.OperationId);
        var result = new List<SinkOperation>();
        var visited = new HashSet<Guid>();
        var visiting = new HashSet<Guid>();

        void Visit(SinkOperation op)
        {
            if (visited.Contains(op.OperationId)) return;
            if (!visiting.Add(op.OperationId)) throw new ArgumentException("Dependency cycle.");
            foreach (var id in op.Dependencies)
                if (byId.TryGetValue(id, out var dependency))
                    Visit(dependency);
            visiting.Remove(op.OperationId);
            visited.Add(op.OperationId);
            result.Add(op);
        }

        foreach (var op in operations) Visit(op);
        return result;
    }
}