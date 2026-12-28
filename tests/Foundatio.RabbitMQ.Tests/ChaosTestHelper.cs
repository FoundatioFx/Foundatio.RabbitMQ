using System;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Aspire.Hosting.Testing;
using Microsoft.Extensions.Logging;

namespace Foundatio.RabbitMQ.Tests;

public class ChaosTestHelper
{
    private readonly AspireFixture _fixture;
    private readonly ILogger _logger;

    public ChaosTestHelper(AspireFixture fixture, ILoggerFactory? loggerFactory = null)
    {
        _fixture = fixture;
        _logger = loggerFactory?.CreateLogger<ChaosTestHelper>() ?? Microsoft.Extensions.Logging.Abstractions.NullLogger<ChaosTestHelper>.Instance;
    }

    public Task FillDiskAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Setting disk_free_limit to 999GB on {Resource} to trigger alarm", resourceName);
        return DockerExecAsync(resourceName, "rabbitmqctl set_disk_free_limit 999GB", cancellationToken);
    }

    public Task ClearDiskAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Resetting disk_free_limit to 10MB on {Resource}", resourceName);
        return DockerExecAsync(resourceName, "rabbitmqctl set_disk_free_limit 10MB", cancellationToken);
    }

    public Task StopNodeAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Killing container for {Resource}", resourceName);
        return RunDockerCommandAsync($"kill {ContainerName(resourceName)}", cancellationToken);
    }

    public Task StartNodeAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Starting container for {Resource}", resourceName);
        return RunDockerCommandAsync($"start {ContainerName(resourceName)}", cancellationToken);
    }

    public async Task WaitForNodeReadyAsync(string resourceName, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadlineCts.CancelAfter(timeout);
        var linkedToken = deadlineCts.Token;

        while (!linkedToken.IsCancellationRequested)
        {
            try
            {
                var output = await DockerExecAsync(resourceName, "rabbitmqctl status", linkedToken);
                if (output.Contains("pid", StringComparison.OrdinalIgnoreCase))
                    return;
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException and not StackOverflowException)
            {
                _logger.LogTrace(ex, "Node {Resource} not ready yet: {Message}, retrying...", resourceName, ex.Message);
            }

            await Task.Delay(TimeSpan.FromSeconds(1), linkedToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        throw new TimeoutException($"Node '{resourceName}' did not become ready within {timeout.TotalSeconds}s");
    }

    public async Task<bool> HasDiskAlarmAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        var output = await DockerExecAsync(resourceName, "rabbitmqctl status", cancellationToken);
        return output.Contains("disk space alarm", StringComparison.OrdinalIgnoreCase);
    }

    public async Task WaitForAlarmActiveAsync(string resourceName, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (await HasDiskAlarmAsync(resourceName, cancellationToken))
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        }

        throw new TimeoutException($"Disk alarm on '{resourceName}' did not activate within {timeout.TotalSeconds}s");
    }

    public async Task WaitForAlarmClearedAsync(string resourceName, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (!await HasDiskAlarmAsync(resourceName, cancellationToken))
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        }

        throw new TimeoutException($"Disk alarm on '{resourceName}' did not clear within {timeout.TotalSeconds}s");
    }

    public Task TriggerMemoryAlarmAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Setting vm_memory_high_watermark to 0.0001 on {Resource} to trigger memory alarm", resourceName);
        return DockerExecAsync(resourceName, "rabbitmqctl set_vm_memory_high_watermark 0.0001", cancellationToken);
    }

    private const string TestResetMemoryWatermark = "0.8";

    public Task ClearMemoryAlarmAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Resetting vm_memory_high_watermark to test default ({Watermark}) on {Resource}", TestResetMemoryWatermark, resourceName);
        return DockerExecAsync(resourceName, $"rabbitmqctl set_vm_memory_high_watermark {TestResetMemoryWatermark}", cancellationToken);
    }

    public Task CloseAllConnectionsAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Force-closing all connections on {Resource}", resourceName);
        return DockerExecAsync(resourceName, "rabbitmqctl close_all_connections chaos-test", cancellationToken);
    }

    /// <summary>
    /// Makes the broker close every connection that has a consumer with ACCESS_REFUSED (403).
    /// </summary>
    public Task RefuseConsumerConnectionsAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Closing consumer connections on {Resource} with ACCESS_REFUSED", resourceName);
        return DockerExecAsync(resourceName, "rabbitmqctl eval \"[C ! {channel_exit, 0, {amqp_error, access_refused, [], none}} || [{connection, C}, {consumer_count, N}] <- rabbit_channel:info_all([connection, consumer_count]), N > 0].\"", cancellationToken);
    }

    public string GetConnectionString(string resourceName)
    {
        var endpoint = _fixture.App.GetEndpoint(resourceName, "amqp");
        return $"amqp://guest:guest@{endpoint.Host}:{endpoint.Port}";
    }

    public async Task<string[]> GetRunningNodesAsync(string resourceName, CancellationToken cancellationToken = default)
    {
        string output = await DockerExecAsync(resourceName, "rabbitmqctl cluster_status --formatter json", cancellationToken);
        using var status = JsonDocument.Parse(output);
        return status.RootElement.GetProperty("running_nodes").EnumerateArray().Select(node => node.GetString()!).ToArray();
    }

    public Task SetBrokerRunningAsync(string resourceName, bool running, CancellationToken cancellationToken) =>
        DockerExecAsync(resourceName, running ? "rabbitmqctl start_app" : "rabbitmqctl stop_app", cancellationToken);

    public Task<string> GetQuorumStatusAsync(string resourceName, string queue, CancellationToken cancellationToken) =>
        DockerExecAsync(resourceName, $"rabbitmq-queues quorum_status {queue}", cancellationToken);

    public async Task<string> CreateQuorumVirtualHostAsync(string resourceName, CancellationToken cancellationToken)
    {
        string virtualHost = $"quorum-{Guid.NewGuid():N}";
        await DockerExecAsync(resourceName, $"rabbitmqctl add_vhost {virtualHost} --default-queue-type quorum", cancellationToken);
        await DockerExecAsync(resourceName, $"rabbitmqctl set_permissions -p {virtualHost} guest .* .* .*", cancellationToken);
        return $"{GetConnectionString(resourceName)}/{virtualHost}";
    }

    private string ContainerName(string resourceName) => $"{_fixture.ContainerPrefix}-{resourceName}";

    private Task<string> DockerExecAsync(string resourceName, string command, CancellationToken cancellationToken)
    {
        return RunDockerCommandAsync($"exec {ContainerName(resourceName)} {command}", cancellationToken);
    }

    private static async Task<string> RunDockerCommandAsync(string args, CancellationToken cancellationToken)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(30));

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = "docker",
            Arguments = args,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true
        };

        process.Start();

        try
        {
            var outputTask = process.StandardOutput.ReadToEndAsync(timeoutCts.Token);
            var errorTask = process.StandardError.ReadToEndAsync(timeoutCts.Token);
            await Task.WhenAll(outputTask, errorTask);
            await process.WaitForExitAsync(timeoutCts.Token);

            if (process.ExitCode != 0)
                throw new InvalidOperationException(
                    $"docker {args} failed (exit code {process.ExitCode}): {await errorTask}");

            return await outputTask;
        }
        catch (OperationCanceledException)
        {
            try { process.Kill(entireProcessTree: true); } catch (InvalidOperationException) { }
            throw;
        }
    }
}
