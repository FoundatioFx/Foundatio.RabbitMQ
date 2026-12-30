using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Aspire.Hosting;
using Aspire.Hosting.Testing;
using Xunit;

namespace Foundatio.RabbitMQ.Tests;

public class AspireFixture : IAsyncLifetime
{
    private static readonly bool _isInfrastructureRequired =
        String.Equals(Environment.GetEnvironmentVariable("CI"), "true", StringComparison.OrdinalIgnoreCase);

    private IDistributedApplicationTestingBuilder? _builder;
    private DistributedApplication? _app;

    internal string ContainerPrefix { get; } = $"foundatio-test-{Guid.NewGuid():N}";
    public DistributedApplication App => _app ?? throw new InvalidOperationException("RabbitMQ test infrastructure is not initialized.");
    public string? MessagingConnectionString { get; private set; }
    public string? MessagingDelayedConnectionString { get; private set; }
    public string? Messaging312ConnectionString { get; private set; }
    public bool ChaosClusterAvailable { get; private set; }
    public bool IsAvailable => MessagingConnectionString is not null;

    public async ValueTask InitializeAsync()
    {
        try
        {
            using var startup = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            startup.CancelAfter(TimeSpan.FromMinutes(3));
            _builder = await DistributedApplicationTestingBuilder.CreateAsync<Projects.Foundatio_RabbitMQ_AppHost>(
                [$"--RabbitMQ:TestContainerPrefix={ContainerPrefix}"], startup.Token);
            _app = await _builder.BuildAsync(startup.Token);
            await _app.StartAsync(startup.Token);

            bool[] isHealthy = await Task.WhenAll(
                WaitUntilHealthyAsync(["messaging"], startup.Token),
                WaitUntilHealthyAsync(["messaging-delayed"], startup.Token),
                WaitUntilHealthyAsync(["chaos-1", "chaos-2", "chaos-3"], startup.Token),
                WaitUntilHealthyAsync(["messaging-3-12"], startup.Token));

            if (isHealthy[0])
                MessagingConnectionString = await _app.GetConnectionStringAsync("messaging");

            if (isHealthy[1])
            {
                var delayedEndpoint = _app.GetEndpoint("messaging-delayed", "amqp");
                MessagingDelayedConnectionString = $"amqp://guest:guest@{delayedEndpoint.Host}:{delayedEndpoint.Port}";
            }

            ChaosClusterAvailable = isHealthy[2];

            if (isHealthy[3])
            {
                var endpoint = _app.GetEndpoint("messaging-3-12", "amqp");
                Messaging312ConnectionString = $"amqp://guest:guest@{endpoint.Host}:{endpoint.Port}";
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not StackOverflowException)
        {
            await DisposeAsync();
            if (_isInfrastructureRequired)
                throw new InvalidOperationException("Required RabbitMQ test infrastructure did not start.", ex);

            Console.Error.WriteLine($"RabbitMQ test infrastructure did not start: {ex.Message}");
        }
    }

    /// <summary>
    /// Locally, a broker that does not start only skips the tests that need it. CI requires every broker.
    /// </summary>
    private async Task<bool> WaitUntilHealthyAsync(string[] resourceNames, CancellationToken cancellationToken)
    {
        try
        {
            await Task.WhenAll(resourceNames.Select(name => App.ResourceNotifications.WaitForResourceHealthyAsync(name, cancellationToken)));
            return true;
        }
        catch (Exception ex) when (!_isInfrastructureRequired)
        {
            Console.Error.WriteLine($"Skipping tests that require {String.Join(", ", resourceNames)}: {ex.Message}");
            return false;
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
        Messaging312ConnectionString = null;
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
