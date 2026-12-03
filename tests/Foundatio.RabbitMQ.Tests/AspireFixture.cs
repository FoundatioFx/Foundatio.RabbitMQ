using System;
using System.Threading;
using System.Threading.Tasks;
using Aspire.Hosting;
using Aspire.Hosting.Testing;
using Xunit;

namespace Foundatio.RabbitMQ.Tests;

public class AspireFixture : IAsyncLifetime
{
    private IDistributedApplicationTestingBuilder? _builder;
    private DistributedApplication? _app;

    internal string ContainerPrefix { get; } = $"foundatio-test-{Guid.NewGuid():N}";
    public DistributedApplication App => _app ?? throw new InvalidOperationException("RabbitMQ test infrastructure is not initialized.");
    public string? MessagingConnectionString { get; private set; }
    public string? MessagingDelayedConnectionString { get; private set; }
    public bool ChaosClusterAvailable { get; private set; }
    public bool IsAvailable => MessagingConnectionString is not null;

    public async ValueTask InitializeAsync()
    {
        try
        {
            using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
            _builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.Foundatio_RabbitMQ_AppHost>(
                [$"--RabbitMQ:TestContainerPrefix={ContainerPrefix}"], startup.Token);
            _app = await _builder.BuildAsync(startup.Token);
            await _app.StartAsync(startup.Token);

            await Task.WhenAll(
                _app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", startup.Token),
                _app.ResourceNotifications.WaitForResourceHealthyAsync("messaging-delayed", startup.Token),
                _app.ResourceNotifications.WaitForResourceHealthyAsync("chaos-1", startup.Token),
                _app.ResourceNotifications.WaitForResourceHealthyAsync("chaos-2", startup.Token),
                _app.ResourceNotifications.WaitForResourceHealthyAsync("chaos-3", startup.Token));

            MessagingConnectionString = await _app.GetConnectionStringAsync("messaging", startup.Token)
                ?? throw new InvalidOperationException("The messaging resource did not provide a connection string.");
            var delayedEndpoint = _app.GetEndpoint("messaging-delayed", "amqp");
            MessagingDelayedConnectionString = $"amqp://guest:guest@{delayedEndpoint.Host}:{delayedEndpoint.Port}";
            ChaosClusterAvailable = true;
        }
        catch (Exception exception) when (exception is not OutOfMemoryException and not StackOverflowException)
        {
            await DisposeAsync();
            if (String.Equals(Environment.GetEnvironmentVariable("CI"), "true", StringComparison.OrdinalIgnoreCase)
                || String.Equals(Environment.GetEnvironmentVariable("GITHUB_ACTIONS"), "true", StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException("Required RabbitMQ test infrastructure did not start.", exception);

            Console.Error.WriteLine($"RabbitMQ test infrastructure did not start: {exception.Message}");
        }
    }

    public async ValueTask DisposeAsync()
    {
        var app = _app;
        var builder = _builder;
        _app = null;
        _builder = null;
        MessagingConnectionString = null;
        MessagingDelayedConnectionString = null;
        ChaosClusterAvailable = false;

        try
        {
            if (app is not null)
                await app.DisposeAsync();
        }
        finally
        {
            if (builder is not null)
                await builder.DisposeAsync();
        }
    }
}
