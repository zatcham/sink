using System.Text.Json;
using System.Text.Json.Serialization;

namespace ZachMatcham.Sink.Protocol;

public static class SinkJson
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = false,
        RespectRequiredConstructorParameters = true,
        RespectNullableAnnotations = true,
        Converters = { new JsonStringEnumConverter(allowIntegerValues: false) }
    };

    public static byte[] Serialize<T>(T message) where T : notnull
    {
        ProtocolValidation.Validate(message);
        return JsonSerializer.SerializeToUtf8Bytes(message, Options);
    }

    public static T Deserialize<T>(ReadOnlySpan<byte> json) where T : notnull
    {
        var message = JsonSerializer.Deserialize<T>(json, Options)
                      ?? throw new JsonException("A protocol message cannot be null.");
        ProtocolValidation.Validate(message);
        return message;
    }
}