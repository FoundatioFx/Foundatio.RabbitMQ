using Xunit;

namespace Foundatio.RabbitMQ.Tests;

[CollectionDefinition(nameof(RabbitMqTestCollection), DisableParallelization = true)]
public class RabbitMqTestCollection : ICollectionFixture<AspireFixture>;
