using System;
using Foundatio.Serializer;

namespace Foundatio.RabbitMQ.Benchmarks;

public sealed class BenchmarkMessage
{
    public required string Payload { get; init; }

    /// <summary>
    /// Creates a message whose serialized body is exactly <paramref name="bodyBytes"/> long
    /// with the serializer the message bus uses by default.
    /// </summary>
    public static BenchmarkMessage OfSize(int bodyBytes)
    {
        int emptyBodyBytes = DefaultSerializer.Instance.SerializeToBytes(new BenchmarkMessage { Payload = String.Empty }).Length;
        ArgumentOutOfRangeException.ThrowIfLessThan(bodyBytes, emptyBodyBytes);

        return new BenchmarkMessage { Payload = new string('x', bodyBytes - emptyBodyBytes) };
    }
}
