using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Messaging.Core.Primitives
{
    // [CQRS] Command = una intención ("haz X").
    // Normalmente se procesa in-process con MediatR,
    // no se publica por RabbitMQ en la integración entre servicios.
    //
    // [DDD] Esto vive en Application de cada microservicio,
    // NUNCA en infraestructura.
    public abstract class Command : Message
    {
    }
}
