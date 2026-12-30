# Foundatio.RabbitMQ benchmarks

Measures how many messages per second `RabbitMQMessageBus` publishes and consumes against a real broker, and how long each message takes.

It exists so that a performance change can show the same table before and after. It is not a test: it asserts nothing about speed, and it does not run in CI.

## Run it

Start the broker from the repository root:

```bash
docker compose up -d rabbitmq
```

Build the solution in Release:

```bash
dotnet build Foundatio.RabbitMQ.slnx -c Release
```

Run every scenario (about 10 minutes):

```bash
dotnet run --no-build -c Release --project benchmarks/Foundatio.RabbitMQ.Benchmarks
```

Build through the solution, not the project. A project built on its own looks for a Foundatio source checkout next to this repository (`ReferenceFoundatioSource` in `build/common.props`) and fails without one.

The report is Markdown on standard output; progress goes to standard error. Add `> results.md` to keep the report.

| Option | Default | Meaning |
| --- | --- | --- |
| `--connection-string` | `ConnectionStrings__messaging`, or `amqp://localhost:5672` | The broker to measure against. |
| `--filter` | all scenarios | Run only the scenarios whose name has all of these space-separated words. Names look like `publish confirms=on durable=off payload=200 publishers=64` and `consume acknowledgement=Automatic prefetch=16 handler-us=100`. |
| `--runs` | 5 | Measured runs per scenario. One run has no spread; the table says `n/a`. |
| `--messages` | sized per scenario | Messages per run. Set it to compare two builds on exactly the same count. |
| `--added-round-trip-ms` | 0 | Network round trip to add between the message bus and the broker. See [Adding a round trip](#adding-a-round-trip). |

Examples:

```bash
dotnet run --no-build -c Release --project benchmarks/Foundatio.RabbitMQ.Benchmarks -- --filter "publish confirms=on"
```

```bash
dotnet run --no-build -c Release --project benchmarks/Foundatio.RabbitMQ.Benchmarks -- --filter consume --added-round-trip-ms 1
```

## Scenarios

**Publish**, 24 scenarios: publisher confirms off and on; durable off and on; 200-byte and 16 KB payloads; 1, 8 and 64 concurrent publishers.

**Consume**, 15 scenarios: `AcknowledgementStrategy.Automatic` with prefetch 1, 16, 100 and unlimited, and `FireAndForget` for reference; each with a handler that does nothing, one that takes 100 µs and one that takes 1 ms.

## Method

### What is measured

Every scenario creates its own exchange and queue and deletes them afterwards. Queues are classic queues. The message bus uses its default serializer and no logger.

**Publish.** The publishers are concurrent tasks that share one `RabbitMQMessageBus`. Each awaits `PublishAsync` in a loop. The messages go to a fanout exchange with one queue bound to it and no consumer.

- The clock starts before the first publish and stops when the queue holds every message of the run. Without confirms `PublishAsync` returns before the broker has the message, so stopping at the last return would count messages that are still in a buffer.
- Latency is the time one `PublishAsync` call takes to return. With confirms that includes waiting for the other publishers and for the broker's confirm. Without confirms it is only the time to hand the message to the client library.
- Durable on means a durable exchange, a durable queue and persistent messages (`IsDurable(true)`, the default). Durable off means none of the three; the queue is then exclusive to the harness, because RabbitMQ 4.3+ refuses other non-durable queues.
- The payload is the size of the serialized message body.

**Consume.** The queue is filled with 200-byte messages first. Then a new `RabbitMQMessageBus` subscribes with one handler. The exchange and queue are durable.

- The clock runs from the start of the first handler call to the start of the last. Connecting and declaring are not timed.
- The time per message is the gap between two consecutive handler starts: the handler, the acknowledgement, and the wait for the next delivery.
- A handler that "takes 100 µs" keeps its thread busy for that long. Timers cannot resolve 100 µs.
- This measures draining a backlog, not a steady flow of new messages.

### Warm-up, message count, runs and spread

- **Runs.** Five measured runs per scenario, all with the same message count. Each starts from an empty queue (publish) or a new, full queue (consume), on a new connection.
- **Rounds.** The runs are interleaved: the harness goes through all scenarios once, then again, five times. A scenario's runs are therefore minutes apart. Five runs back to back agreed with each other far better than with the same five runs ten minutes later, because the machine has slow and fast minutes. Interleaving puts that drift into the spread of every row instead of into the median of a few.
- **Warm-up.** Every measured run follows an unmeasured one of about half a second on the same connection and queue. The first time a scenario runs, the warm-up starts at 200 messages and repeats with four times as many until it lasts half a second. That also warms the JIT and gives the rate used to size the runs.
- **Message count.** Each measured run handles the number of messages that takes about two seconds at the warm-up rate, rounded down to two digits. The count is at least 200 and at most 200,000, and at most 1 GiB of payload (65,536 messages of 16 KB). The table states the count. `--messages` fixes it instead.
- **Spread.** The table gives the median run, the slowest and the fastest run, and the spread: fastest minus slowest, divided by the median. p50 and p99 are taken per run; the table gives the median of the five.

A number without its spread is not evidence. A difference between two rows that is smaller than the spread of either is not a result.

### Why a timed loop and not BenchmarkDotNet

BenchmarkDotNet answers "how long does one call take" for a method it invokes as often as it chooses. This benchmark asks something else:

- The result is messages per second under N concurrent callers, and the p50 and p99 of a latency distribution. BenchmarkDotNet reports neither without the same hand-written loop inside the benchmark method.
- Every run has to start from a known broker state: an empty queue, or a backlog of a known size. That needs a fixed number of messages per run, which BenchmarkDotNet decides for itself.
- One operation is a broker round trip of 100 µs or more. The nanosecond precision BenchmarkDotNet is built for buys nothing here.

A `Stopwatch` loop also adds no dependency, and the whole method fits in `PublishBenchmark.cs` and `ConsumeBenchmark.cs`.

### Adding a round trip

A broker in the same machine answers in about 150 µs. A broker across a network takes longer, and anything that waits for the broker once per message slows down in proportion.

`--added-round-trip-ms` puts a TCP relay between the measured message bus and the broker. The relay holds every segment for a fixed time in each direction. At startup the harness measures the round trip with and without the relay and shortens the hold by what relaying itself costs, so that the round trip grows by about what was asked for. The report states the round trip it measured; quote that number, not the option.

- Only the message bus being measured goes through the relay. The harness's own connections do not.
- Use it for the rows that wait for the broker once per message or per batch: confirmed publishes and limited prefetch. Rows that stream without waiting are not comparable with and without the relay: it keeps a core busy and cuts the stream into different segments. Publishing without confirms came out up to 18% higher through it in one pass and up to 16% lower in another.
- The relay keeps one thread busy while traffic flows, because timers cannot resolve fractions of a millisecond.
- Below about 0.5 ms the relay's own cost is as large as the delay and the result is less exact.
- `amqp://` only.

### Reference environment

The baseline in the pull request that added this project was measured here. The report prints the same facts for every run.

| | |
| --- | --- |
| Machine | 4 virtual cores, Intel Xeon @ 2.30 GHz (KVM guest), 15.7 GB memory |
| Disk | ext4 on a virtual disk, mounted `nobarrier` |
| OS | Ubuntu 24.04.5 LTS, Linux 6.18 |
| Runtime | .NET 10.0.16 |
| Client | RabbitMQ.Client 7.2.2 |
| Broker | RabbitMQ 4.2.5 on Erlang 27, default configuration, from `docker-compose.yml` (`rabbitmq:4.2.5-management`), Docker 29.10.2, same machine |
| Round trip to the broker | 135 µs to 200 µs |

**Repeatability.** Two passes of all 39 scenarios, ten minutes apart, on the same build:

- The two medians of a row differed by 1.9% for the middle row and by 11.8% for the worst.
- No row differed by more than the larger of its two spreads.

So on this machine the spread does cover what a second pass changes. Check that on yours before you trust a small difference: run the same build twice.

### What the numbers do not tell you

- The broker and the benchmark share four cores. With 64 publishers or a busy handler they compete for CPU. The numbers do not transfer to another machine; compare before and after on the same one, in the same session.
- Durable publishing with confirms waits for the disk. The reference disk is mounted `nobarrier`, which makes that wait shorter than on most hardware. Expect lower numbers for those rows elsewhere.
- One broker node, one classic queue. Nothing here says anything about quorum queues or clusters.

## Using it for a performance change

1. Run the scenarios the change is about on `main` and on the branch, on the same machine, one after the other. Use `--filter` to keep it short.
2. Put both tables and the environment block in the pull request.
3. Claim a difference only when it is larger than the spread of both rows.
4. For a small difference, run `main` a second time. Two passes of the same build show how much they differ with no change at all.

## Not in CI, not packed

The project is part of the solution so that it keeps compiling. It is not a test project, so `dotnet test` does not start it, and `IsPackable` is `false` (`benchmarks/Directory.Build.props`), so `dotnet pack` skips it.
