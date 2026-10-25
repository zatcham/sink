using System.Security.Cryptography;

namespace ZachMatcham.Sink.Algorithms;

public static class PayloadHasher
{
    public static string Hash(ReadOnlySpan<byte> payload)
    {
        return Convert.ToHexStringLower(SHA256.HashData(payload));
    }
}