using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Messaging.Core.Primitives
{
    // [DDD] Event = "esto YA pasó en mi dominio".
    // Este sí cruza bounded contexts vía mensajería asíncrona.
    //
    // [Integración] Otros servicios se pueden suscribir a este evento
    // sin acoplarse a mi base de datos ni a mis modelos internos.
    public abstract class Event : Message
    {
        // Ahora las clases hijas pueden asignarla en su ctor,
        // pero sigue siendo solo lectura hacia afuera.
        public virtual string? RoutingKey { get; protected init; }
    }
}
