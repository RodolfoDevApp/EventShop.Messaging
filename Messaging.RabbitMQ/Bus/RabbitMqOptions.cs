using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Messaging.RabbitMQ.Bus
{
    // [IoC] Este POCO se registra usando el Options Pattern
    //       (IOptions<RabbitMqOptions>) dentro de AddMessagingRabbitMq(...).
    //
    // [Infra] Cada microservicio configura estos valores en su startup,
    //         ej. ServiceName = "catalog", HostName = "rabbitmq", etc.
    public sealed class RabbitMqOptions
    {
        // Conexión a RabbitMQ
        public string HostName { get; set; } = "localhost";
        public int Port { get; set; } = 5672;
        public string UserName { get; set; } = "guest";
        public string Password { get; set; } = "guest";
        public string VirtualHost { get; set; } = "/";

        // Identidad del microservicio.
        // Esto lo usamos para nombrar colas, exchanges, etc.
        public string ServiceName { get; set; } = "service";

        // Nombre del exchange principal tipo topic.
        // Si no lo seteas, usamos "<ServiceName>.events".
        public string? ExchangeName { get; set; }
        public string ExchangeType { get; set; } = "topic";

        // Prefetch para control de backpressure del consumidor.
        public ushort PrefetchCount { get; set; } = 16;

        // Confirms del publisher (garantiza "lo recibió el broker").
        public bool PublisherConfirms { get; set; } = true;
        public TimeSpan PublishConfirmTimeout { get; set; } = TimeSpan.FromSeconds(5);

        // Política de reintentos antes de mandar a DLQ.
        public int MaxRetryAttempts { get; set; } = 5;
        public int RetryDelayMilliseconds { get; set; } = 5000;

        // Cómo resolver routing key en Publish si el Event no la definió.
        public Func<Type, string>? RoutingKeyResolver { get; set; } = t => t.Name;

        // Cómo nombrar la cola local para un tipo de evento.
        // default: "<ServiceName>.<Evento>"
        public Func<Type, string, string>? QueueNameResolver { get; set; }
            = (eventType, serviceName) => $"{serviceName}.{eventType.Name}";

        internal string ResolveExchange()
        {
            return string.IsNullOrWhiteSpace(ExchangeName)
                ? $"{ServiceName}.events"
                : ExchangeName!;
        }

        internal string ResolveRetryExchange()
        {
            return $"{ResolveExchange()}.retry";
        }

        internal string ResolveDeadLetterExchange()
        {
            return $"{ResolveExchange()}.dlq";
        }
    }
}
