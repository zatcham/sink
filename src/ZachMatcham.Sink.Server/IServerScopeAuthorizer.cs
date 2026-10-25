using System.Security.Claims;

namespace ZachMatcham.Sink.Server;

public interface IServerScopeAuthorizer
{
    ValueTask AuthoriseAsync(ClaimsPrincipal principal, string scope, CancellationToken ct = default);
}

public sealed class ClaimScopeAuthorizer : IServerScopeAuthorizer
{
    public ValueTask AuthoriseAsync(ClaimsPrincipal principal, string scope, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (principal.Identity?.IsAuthenticated != true || !principal.HasClaim("sink_scope", scope))
            throw new UnauthorizedAccessException("Scope access denied.");
        return ValueTask.CompletedTask;
    }
}