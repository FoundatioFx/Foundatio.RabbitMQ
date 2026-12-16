using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using RabbitMQ.Client;

namespace Foundatio.RabbitMQ.Tests.Messaging;

/// <summary>
/// Counts the connections opened after <see cref="OnConnecting"/> is set and lets a test delay or fail them.
/// <see cref="OnChannelCall"/> sees the name of each method called on a channel and can throw to fail the call.
/// </summary>
internal sealed class InterceptedMessageBus(RabbitMQMessageBusOptions options) : RabbitMQMessageBus(options)
{
    private int _connectionAttempts;

    public Func<int, Task>? OnConnecting { get; set; }
    public Action<string>? OnChannelCall { get; init; }
    public int ConnectionAttempts => Volatile.Read(ref _connectionAttempts);

    internal override async Task<IConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (OnConnecting is { } onConnecting)
            await onConnecting(Interlocked.Increment(ref _connectionAttempts));

        var connection = await base.CreateConnectionAsync(cancellationToken);
        return OnChannelCall is null ? connection : Interceptor<IConnection>.Wrap(connection, OnChannelCall);
    }

    private class Interceptor<T> : DispatchProxy where T : class
    {
        private T _target = null!;
        private Action<string> _onChannelCall = null!;

        public static T Wrap(T target, Action<string> onChannelCall)
        {
            var proxy = Create<T, Interceptor<T>>();
            var interceptor = (Interceptor<T>)(object)proxy;
            interceptor._target = target;
            interceptor._onChannelCall = onChannelCall;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (_target is IChannel)
                _onChannelCall(targetMethod!.Name);

            object? result = targetMethod!.Invoke(_target, args);
            return result is Task<IChannel> channel ? WrapChannelAsync(channel) : result;
        }

        private async Task<IChannel> WrapChannelAsync(Task<IChannel> channel)
        {
            return Interceptor<IChannel>.Wrap(await channel, _onChannelCall);
        }
    }
}
