using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Messaging.Core.Primitives
{
    // [DDD] Tipo base común que toda comunicación (Commands / Events)
    //       puede heredar. No depende de infraestructura.
    //
    // [Observabilidad] Estos metadatos (CorrelationId, CausationId)
    // nos permiten trazar flujos entre microservicios y explicar
    // qué disparó qué.
    public abstract class Message
    {
        // Identificador único del mensaje.
        public Guid Id { get; init; } = Guid.NewGuid();

        // Identificador lógico de la operación/saga global.
        public string? CorrelationId { get; init; }

        // Mensaje que causó este mensaje (p.ej. comando -> evento).
        public string? CausationId { get; init; }

        // Timestamp estandarizado.
        public DateTimeOffset OccurredOnUtc { get; init; } = DateTimeOffset.UtcNow;
    }
}
