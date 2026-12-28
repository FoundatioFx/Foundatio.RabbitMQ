using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

public class RabbitMqConnectionTests(ITestOutputHelper output) : TestWithLoggingBase(output)
{
    [Fact]
    public async Task PublishAsync_WhenHostAcceptsTcpButNeverResponds_FailsWithinHandshakeTimeout()
    {
        // Arrange
        var silentBroker = new TcpListener(IPAddress.Loopback, 0);
        silentBroker.Start();
        int port = ((IPEndPoint)silentBroker.LocalEndpoint).Port;
        var accepting = AcceptAndHoldConnectionsAsync(silentBroker);

        try
        {
            await using var messageBus = new RabbitMQMessageBus(o => o
                .ConnectionString($"amqp://guest:guest@127.0.0.1:{port}")
                .LoggerFactory(Log));

            // Act
            var publish = messageBus.PublishAsync(new SimpleMessageA { Data = "unreachable" }, cancellationToken: TestCancellationToken);
            var completed = await Task.WhenAny(publish, Task.Delay(TimeSpan.FromSeconds(30), TestCancellationToken));

            // Assert
            Assert.Same(publish, completed);
            var exception = await Assert.ThrowsAsync<MessageBusException>(() => publish);
            Assert.IsType<BrokerUnreachableException>(exception.InnerException);
        }
        finally
        {
            silentBroker.Stop();
            await accepting;
        }
    }

    private static async Task AcceptAndHoldConnectionsAsync(TcpListener listener)
    {
        var held = new List<TcpClient>();
        try
        {
            while (true)
                held.Add(await listener.AcceptTcpClientAsync());
        }
        catch (Exception ex) when (ex is ObjectDisposedException or SocketException or InvalidOperationException)
        {
            foreach (var client in held)
                client.Dispose();
        }
    }
}
