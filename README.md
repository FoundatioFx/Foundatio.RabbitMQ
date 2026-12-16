![Foundatio](https://raw.githubusercontent.com/FoundatioFx/Foundatio/master/media/foundatio-dark-bg.svg#gh-dark-mode-only "Foundatio")![Foundatio](https://raw.githubusercontent.com/FoundatioFx/Foundatio/master/media/foundatio.svg#gh-light-mode-only "Foundatio")

[![Build status](https://github.com/FoundatioFx/Foundatio.RabbitMQ/workflows/Build/badge.svg)](https://github.com/FoundatioFx/Foundatio.RabbitMQ/actions)
[![NuGet Version](http://img.shields.io/nuget/v/Foundatio.RabbitMQ.svg?style=flat)](https://www.nuget.org/packages/Foundatio.RabbitMQ/)
[![feedz.io](https://img.shields.io/badge/endpoint.svg?url=https%3A%2F%2Ff.feedz.io%2Ffoundatio%2Ffoundatio%2Fshield%2FFoundatio.RabbitMQ%2Flatest)](https://f.feedz.io/foundatio/foundatio/packages/Foundatio.RabbitMQ/latest/download)
[![Discord](https://img.shields.io/discord/715744504891703319)](https://discord.gg/6HxgFCx)

Pluggable foundation blocks for building loosely coupled distributed apps.

## ✨ Why Choose Foundatio?

- 🔌 **Pluggable implementations** - Swap Redis, Azure, AWS, or in-memory with no code changes
- 🧪 **Developer friendly** - In-memory implementations for fast local development and testing
- 💉 **DI native** - Built for Microsoft.Extensions.DependencyInjection
- 🎯 **Interface-first** - Code against abstractions, not implementations
- ⚡ **Production ready** - Battle-tested in high-scale applications
- 🔄 **Consistent APIs** - Same patterns across caching, queues, storage, and more

## 🧱 Core Building Blocks

| Feature | Description |
|---------|-------------|
| [**Caching**](https://foundatio.dev/guide/caching) | In-memory, Redis, and hybrid caching with automatic invalidation |
| [**Queues**](https://foundatio.dev/guide/queues) | Reliable message queuing with Redis, Azure, AWS SQS |
| [**Locks**](https://foundatio.dev/guide/locks) | Distributed locking and throttling |
| [**Messaging**](https://foundatio.dev/guide/messaging) | Pub/sub with Redis, RabbitMQ, Kafka, Azure Service Bus |
| [**Jobs**](https://foundatio.dev/guide/jobs) | Background job processing with queue integration |
| [**File Storage**](https://foundatio.dev/guide/storage) | Unified file API for disk, S3, Azure Blob, and more |
| [**Resilience**](https://foundatio.dev/guide/resilience) | Retry policies, circuit breakers, and timeouts |

## 🚀 Quick Start

```bash
dotnet add package Foundatio.RabbitMQ
```

```csharp
// Messaging
IMessageBus messageBus = new RabbitMQMessageBus(o => o
    .ConnectionString("amqp://localhost"));
await messageBus.PublishAsync(new MyMessage { Data = "Hello" });
```

## 📦 Provider Implementations

| Provider | Caching | Queues | Messaging | Storage | Locks |
|----------|---------|--------|-----------|---------|-------|
| [In-Memory](https://foundatio.dev/guide/implementations/in-memory) | ✅ | ✅ | ✅ | ✅ | ✅ |
| [Redis](https://github.com/FoundatioFx/Foundatio.Redis) | ✅ | ✅ | ✅ | ✅ | ✅ |
| [Azure Storage](https://github.com/FoundatioFx/Foundatio.AzureStorage) | | ✅ | | ✅ | |
| [Azure Service Bus](https://github.com/FoundatioFx/Foundatio.AzureServiceBus) | | ✅ | ✅ | | |
| [AWS (S3/SQS/SNS)](https://github.com/FoundatioFx/Foundatio.AWS) | | ✅ | ✅ | ✅ | |
| [RabbitMQ](https://github.com/FoundatioFx/Foundatio.RabbitMQ) | | | ✅ | | |
| [Kafka](https://github.com/FoundatioFx/Foundatio.Kafka) | | | ✅ | | |
| [Aliyun](https://github.com/FoundatioFx/Foundatio.Aliyun) | | | | ✅ | |
| [SFTP](https://github.com/FoundatioFx/Foundatio.Storage.SshNet) | | | | ✅ | |

## 📚 Learn More

**👉 [Complete Documentation](https://foundatio.dev)**

### Delayed Message Delivery

Foundatio.RabbitMQ supports delayed message delivery via the `DeliveryDelay` option on `PublishAsync`.

**Current behavior:**

1. **RabbitMQ < 4.3 with plugin installed**: If the [`rabbitmq_delayed_message_exchange`](https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/) plugin is detected, it is used for delayed delivery. A warning is logged because the plugin is deprecated and will not work on RabbitMQ 4.3+.
2. **RabbitMQ < 4.3 without plugin**: Falls back to an in-memory delay scheduler provided by `MessageBusBase`. Messages are held in process memory and delivered after the delay. **This is not durable** -- delayed messages are lost if the process restarts.
3. **When the RabbitMQ server version is detected as >= 4.3**: The plugin probe is skipped (the plugin depends on Mnesia, which was removed in 4.3), and the in-memory fallback is used automatically. If the server version cannot be determined from `ServerProperties["version"]`, the probe may still be attempted before falling back.

**Migration guidance:**

The `rabbitmq_delayed_message_exchange` plugin is [archived and no longer maintained](https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/). RabbitMQ 4.3 removes Mnesia, making the plugin incompatible. If you rely on delayed messages:

- On RabbitMQ < 4.3: The plugin still works but logs a deprecation warning at startup.
- On RabbitMQ >= 4.3: Delayed messages use the in-memory fallback automatically. Be aware that these are not durable across process restarts.
- For durable delayed delivery on RabbitMQ 4.3+, consider implementing TTL + Dead-Letter Exchange patterns or using an external scheduler.
- `UseDelayedRetries()` (RabbitMQ 4.3+ quorum queues) is a different feature: it adds a back-off before a *failed* message is redelivered. It does not delay messages at publish time, so it does not replace `DeliveryDelay`.
- The deprecation warning is logged once per message bus instance, when the plugin is first detected.

### RabbitMQ 4.3 Feature Support

**Supported (AMQP 0.9.1 compatible):**

- 32 strict message priority levels on quorum queues (via `UseMessagePriority()`)
- Delayed retries with linear backoff (via `UseDelayedRetries()`)
- Per-queue consumer timeouts (via `ConsumerTimeout()`)
- Single active consumer (via `UseSingleActiveConsumer()`)

**Not supported (require AMQP 1.0 protocol):**

- `x-opt-delivery-time` annotation -- per-message delayed retry override via the `modified` disposition outcome. AMQP 0.9.1 `basic.nack`/`basic.reject` do not support annotations.
- `x-opt-delivery-delay` annotation -- relative delay for the enterprise Message Scheduler / Delayed Queue plugin.
- Rejected-by and rejection reason -- returned to publishers in the AMQP 1.0 `Rejected` outcome.
- Consumer activity notification -- signaled via AMQP 1.0 flow frames for single active consumer state transitions.

This library uses the `RabbitMQ.Client` package (AMQP 0.9.1). To use AMQP 1.0 features, consider the [Amqp.Net Lite](https://github.com/Azure/amqpnetlite) library or the [RabbitMQ AMQP 1.0 .NET client](https://github.com/rabbitmq/rabbitmq-amqp-dotnet-client).

### Connection Recovery

The RabbitMQ client automatically reconnects after a dropped connection (network failure, broker restart, rolling upgrade) and restores exchanges, queues, bindings and consumers. `NetworkRecoveryInterval` controls the time between attempts.

The broker can also end a subscription without dropping the connection: it cancels the consumer when the queue is deleted or its home node goes down, and it closes the channel when a handler exceeds the delivery acknowledgement timeout (`consumer_timeout`, 30 minutes by default). The client does not recover from these, so the message bus rebuilds the subscription itself on a new connection. It retries until it succeeds, waiting `NetworkRecoveryInterval` (5 seconds by default) between attempts and backing off up to 30 seconds.

What to expect:

- Look for the warnings `Consumer was cancelled by the broker` or `Subscriber channel was closed by the broker`, followed by `Resubscribed after N attempt(s)`. Repeated `Unable to resubscribe` warnings, which become errors after one minute, mean the broker cannot be reached or the queue cannot be declared.
- With `AcknowledgementStrategy.Automatic`, a message that was still being handled when the channel was lost is redelivered by the broker, so handlers should be idempotent. With the default `FireAndForget`, messages already delivered to the client are lost.
- A running handler delays the broker's cancel notification for that channel, because deliveries and notifications are processed in order. Keep handlers shorter than the acknowledgement timeout, or raise `consumer_timeout`.
- If the broker closes the publisher channel while the connection stays open (for example after its exchange is deleted), the next publish recreates the channel and redeclares the exchange.
- For durable subscribers on a cluster, prefer quorum queues (`UseQuorumQueues()`). A classic queue lives on a single node and is unavailable while that node restarts.

### Retries and Dead-Lettering

With `AcknowledgementStrategy.Automatic`, a message whose handler throws is retried up to `DeliveryLimit` times (default 2):

- **Quorum queues:** the message is rejected back to the queue and the broker redelivers it.
- **Classic queues:** the message is republished with an `x-delivery-count` header **directly to the failing subscriber's queue**, through the default exchange, so other subscribers of the same topic never see the retry. This requires the connection's user to have write permission on `amq.default` in the virtual host; without it the broker closes the channel with a 403.

If a classic retry cannot be republished (for example while the publisher connection is recovering), the original message is returned to the queue instead of being acknowledged, so it is not lost. Delivery is at-least-once: handlers can see a message more than once.

When the retries are exhausted, the message is rejected **without requeueing**. The broker then dead-letters it to the exchange configured with `DeadLetterExchange(...)` (or a vhost policy) and drops it when none is configured. Configure a dead-letter exchange for every queue whose messages must not be lost.

The retry count is enforced by this library. `UseQuorumQueues()` does not set the broker's `x-delivery-limit`, so RabbitMQ's own limit (20 since 4.0) acts as a safety net for redeliveries that are not handler failures, such as a dropped connection or a stale consumer. Those redeliveries also count toward the broker's limit. Calling `DeliveryLimit(n)` additionally sets `x-delivery-limit` on the queue. A queue created by an earlier version already carries `x-delivery-limit=2`; the bus keeps consuming from it and logs a warning, and the old limit stays until the queue is deleted or recreated.

### Production Checklist

| Area | Recommendation |
| --- | --- |
| Queue type | Use quorum queues (`UseQuorumQueues()`) for durable subscribers on a cluster. A classic queue lives on one node and is unavailable while that node restarts. |
| Acknowledgements | `FireAndForget` (default) is at-most-once: messages already delivered are lost if the process or connection dies. Use `Automatic` when messages must not be lost, and make handlers idempotent. |
| Prefetch | `PrefetchCount` defaults to the larger of twice the processor count and 16, so a consumer never buffers an unbounded number of unacknowledged messages. RabbitMQ recommends 100-300 for most workloads; `0` means unlimited. It applies to `Automatic` acknowledgements only. |
| Dead-lettering | Configure `DeadLetterExchange(...)` or a vhost policy so exhausted messages are kept. Without one they are dropped. |
| Publishing | `PublisherConfirmsEnabled()` waits for the broker to confirm each publish. `PublishRecoveryTimeout` controls how long publishes wait for a dropped connection to recover. |
| Detecting dead connections | Keep heartbeats enabled (`RequestedHeartbeat`, 60 seconds by default); lower values detect failures faster. |
| Long-running handlers | A handler that runs longer than the broker's acknowledgement timeout (30 minutes by default) loses its channel. Keep handlers short or raise `consumer_timeout`; the bus recovers, but the message is redelivered. |
| Permissions | Classic retries need write permission on `amq.default` (see Retries and Dead-Lettering). |
| Rolling upgrades | Expect warnings about cancelled consumers and recovered connections during broker restarts, followed by `Resubscribed`. Alert on repeated `Unable to resubscribe` errors. |

### OpenTelemetry

Foundatio automatically propagates W3C trace context (`traceparent` / `tracestate`) through message headers. On publish, the current `Activity.Id` is stored as the message's `CorrelationId`; on receive, Foundatio starts a new `Activity` parented to that ID, linking consumer spans back to the publisher's trace.

To collect Foundatio's application-level message spans, add the `"Foundatio"` source:

```csharp
.AddSource("Foundatio")
```

For additional **transport-level** visibility (AMQP channel operations, network round-trips), the `RabbitMQ.Client` 7.x library emits its own spans:

```csharp
.AddSource("RabbitMQ.Client.*")
```

A complete tracing setup:

```csharp
services.AddOpenTelemetry().WithTracing(tracing =>
{
    tracing.AddSource("Foundatio");          // message publish/handle spans
    tracing.AddSource("RabbitMQ.Client.*");  // AMQP transport spans (optional)
    tracing.AddOtlpExporter();
});
```

> **Note:** The [`RabbitMQ.Client.OpenTelemetry`](https://www.nuget.org/packages/RabbitMQ.Client.OpenTelemetry/) package (currently pre-release) is NOT required -- Foundatio handles cross-process trace propagation at the application level. That package adds an alternative propagation mechanism at the transport level which is redundant when using Foundatio.

### Core Features

- [Getting Started](https://foundatio.dev/guide/getting-started) - Installation and setup
- [Caching](https://foundatio.dev/guide/caching) - In-memory, Redis, and hybrid caching with invalidation
- [Queues](https://foundatio.dev/guide/queues) - FIFO message delivery with lock renewal and retry policies
- [Locks](https://foundatio.dev/guide/locks) - Distributed locking with null handling patterns
- [Messaging](https://foundatio.dev/guide/messaging) - Pub/sub with size limits and notification patterns
- [File Storage](https://foundatio.dev/guide/storage) - Unified file API across providers
- [Jobs](https://foundatio.dev/guide/jobs) - Background job processing and hosted service integration

### Advanced Topics

- [Resilience](https://foundatio.dev/guide/resilience) - Retry policies, circuit breakers, and timeouts
- [Serialization](https://foundatio.dev/guide/serialization) - Serializer configuration and performance
- [Dependency Injection](https://foundatio.dev/guide/dependency-injection) - DI setup and patterns
- [Configuration](https://foundatio.dev/guide/configuration) - Options and settings

## 📦 CI Packages (Feedz)

Want the latest CI build before it hits NuGet? Add the Feedz source and install the pre-release version:

```bash
dotnet nuget add source https://f.feedz.io/foundatio/foundatio/nuget -n foundatio-feedz
dotnet add package Foundatio.RabbitMQ --prerelease
```

Or add to your `NuGet.config`:

```xml
<configuration>
  <packageSources>
    <add key="foundatio-feedz" value="https://f.feedz.io/foundatio/foundatio/nuget" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="foundatio-feedz">
      <package pattern="Foundatio.*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
```

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request. See our [documentation](https://foundatio.dev) for development guidelines.

**Development Setup:**

To run the integration suite locally, start Docker and build the delayed-exchange image from the repository root with `docker build -t foundatiorabbitmq-rabbitmq-delayed:latest build`.

1. Clone the repository
2. Open `Foundatio.RabbitMQ.slnx` in Visual Studio or VS Code
3. Run `dotnet build` to build
4. Run `dotnet test` to run tests

## 📄 License

Apache 2.0 License

## Thanks to all the people who have contributed

[![contributors](https://contributors-img.web.app/image?repo=foundatiofx/Foundatio.RabbitMQ)](https://github.com/foundatiofx/Foundatio.RabbitMQ/graphs/contributors)
