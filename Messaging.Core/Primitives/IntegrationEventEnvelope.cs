using System;

namespace Messaging.Core.Primitives
{
    // Sobre genérico que viaja por RabbitMQ
    public sealed class IntegrationEventEnvelope : Event
    {
        public IntegrationEventEnvelope(
            string type,
            string payloadJson,
            DateTime occurredAtUtc)
        {
            Type = type;
            PayloadJson = payloadJson;
            OccurredAtUtc = occurredAtUtc;

            // 👇 clave: usar el tipo como routing key
            RoutingKey = type;      // "ProductCreated", etc.
        }

        public string Type { get; }
        public string PayloadJson { get; }
        public DateTime OccurredAtUtc { get; }
    }
}
