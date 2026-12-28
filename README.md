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

The broker can also end a subscription without dropping the connection: it cancels the consumer when the queue is deleted or its home node goes down, and it closes the channel, or cancels the consumer on RabbitMQ 4.3+, when a handler exceeds the delivery acknowledgement timeout (`consumer_timeout`, 30 minutes by default). The client does not recover from these, so the message bus rebuilds the subscription itself on a new connection. It retries until it succeeds, waiting `NetworkRecoveryInterval` (5 seconds by default) between attempts and backing off up to 30 seconds.

What to expect:

- Look for the warnings `Consumer was cancelled by the broker` or `Subscriber channel was closed by the broker`, followed by `Resubscribed after N attempt(s)`. Repeated `Unable to resubscribe` warnings, which become errors after one minute, mean the broker cannot be reached or the queue cannot be declared.
- With `AcknowledgementStrategy.Automatic`, a message that was still being handled when the channel was lost is redelivered by the broker, so handlers should be idempotent. With the default `FireAndForget`, messages already delivered to the client are lost.
- A running handler delays both the broker's cancel notification and the reconnect after a dropped connection, because the client waits for it to finish. Keep handlers shorter than the acknowledgement timeout, or raise `consumer_timeout`.
- If the broker closes only the publisher channel (for example because a message exceeds the broker's `max_message_size` or the exchange was deleted), the next publish recreates the channel and redeclares the exchange. Deleting an exchange also deletes its queue bindings, and those only come back when each subscriber resubscribes or restarts.
- For durable subscribers on a cluster, prefer quorum queues (`UseQuorumQueues()`). A classic queue lives on a single node and is unavailable while that node restarts.

### Retries and Dead-Lettering

With `AcknowledgementStrategy.Automatic`, a message whose handler throws is retried up to `DeliveryLimit` times (default 2):

- **Quorum queues:** the message is rejected back to the queue and the broker redelivers it.
- **Classic queues:** the message is republished with an `x-delivery-count` header **directly to the failing subscriber's queue**, through the default exchange, so other subscribers of the same topic never see the retry. The original is acknowledged only after the broker confirms the retry; if that fails, it goes back to the queue after `NetworkRecoveryInterval` (5 seconds by default) and is delivered again. If the acknowledgement itself is lost, the broker can deliver the original again next to its retry; the retry's `x-original-message-id` header holds the original's message ID. This requires the connection's user to have write permission on `amq.default` in the virtual host; without it every retry fails with a 403.

When the retries are exhausted, the message is rejected **without requeueing**. The broker then dead-letters it to the exchange configured with `DeadLetterExchange(...)` (or a vhost policy) and drops it when none is configured. Configure a dead-letter exchange for every queue whose messages must not be lost. A classic retry is published with the queue name as its routing key, so if the dead-letter exchange routes by key, pass the key to use as the second argument of `DeadLetterExchange(...)`.

This library enforces `DeliveryLimit` whenever a handler fails. Quorum queues also have a limit in the broker (20 since RabbitMQ 4.0), which covers redeliveries that don't come from a failing handler, such as dropped connections. `UseQuorumQueues()` leaves the broker's limit alone; calling `DeliveryLimit(n)` also sets it to `n`.

- Redeliveries after a dropped connection also raise the count that `DeliveryLimit` is compared with, so a message can have fewer retries left when its handler first fails.
- Earlier versions always set the broker's limit to 2. A queue keeps the limit it was created with, and a policy can't raise it. The message bus keeps consuming from such a queue and logs a warning; recreate the queue to get the broker's default.

### Production Checklist

Queue settings apply when the queue is created, and the broker refuses to redeclare an existing queue with different ones. To change them, recreate the queue, or use a policy for the settings that RabbitMQ allows in one.

| Area | Recommendation |
| --- | --- |
| Queue | By default a subscriber's queue is exclusive: it is deleted with its messages when the connection closes. For durable subscribers, set `SubscriptionQueueName(...)` and call `UseQuorumQueues()`, or on a single node use a classic queue with `IsSubscriptionQueueExclusive(false)` and `SubscriptionQueueAutoDelete(false)`. |
| Acknowledgements | `FireAndForget` (default) is at-most-once: a message is lost if its handler throws, or if the process or connection dies first. When messages must not be lost, use `Automatic` with a durable subscriber's queue, and make handlers idempotent. |
| Prefetch | With `Automatic`, choose `PrefetchCount` deliberately: the default of 100 suits fast handlers, use less for slow ones. With 0 there is no limit, and one consumer can pull the whole backlog into memory. It has no effect with `FireAndForget`. |
| Dead-lettering | Set `DeadLetterExchange(...)` or a vhost policy, and create that exchange and a queue bound to it with the matching routing key yourself: this library creates neither. By default the broker silently drops messages it can't route there, and can lose them if a node fails. To avoid both on quorum queues, pass `DeadLetterStrategy.AtLeastOnce` to `DeadLetterExchange(...)` and set `OverflowBehavior(QueueOverflowBehavior.RejectPublish)`: the message then stays in its queue until the dead-letter queue confirms it. |
| Publishing | Turn on `PublisherConfirmsEnabled()` for messages that must not be lost: each publish then waits for the broker's confirmation. Without it, a publish can be lost with no error. Even a confirmed message is dropped if no subscriber's queue exists yet. `PublishRecoveryTimeout` controls how long publishes wait for a dropped connection to recover. |
| Detecting dead connections | Keep heartbeats enabled (`RequestedHeartbeat`, 60 seconds by default). Lower values detect failures faster, but below 5 seconds they are likely to cause false alarms. |
| Acknowledgement timeout | The broker ends the subscription and redelivers when a message isn't acknowledged in time (30 minutes by default). The time starts at delivery, so messages waiting in the prefetch buffer count too: keep `PrefetchCount` times the handler duration, including retries on classic queues, below the timeout, or raise it (`consumer_timeout`, or `ConsumerTimeout(...)` for quorum queues on RabbitMQ 4.3+). |
| Permissions | `DeadLetterExchange(...)` needs read permission on the queue and write permission on the exchange. |
| Rolling upgrades | List every node in `Hosts(...)` so that clients can reconnect to another one. Expect warnings about cancelled consumers and lost connections, and possibly recovery errors, until `Resubscribed` or `recovery succeeded` is logged at information level. Alert on `Unable to resubscribe` errors and on recovery errors that keep repeating. |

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
