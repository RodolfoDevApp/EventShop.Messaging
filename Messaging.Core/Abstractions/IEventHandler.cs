using Messaging.Core.Primitives;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Messaging.Core.Abstractions
{
    // [DDD] Cada microservicio implementa IEventHandler<TEvent>
    // para reaccionar a eventos que vienen de OTRO bounded context.
    //
    // [Clean Architecture]
    // La implementación concreta del handler vive en la capa Application
    // del microservicio que consume el evento.
    //
    // [IoC] Estos handlers se registran en el contenedor DI del
    // microservicio, no aquí en la librería.
    public interface IEventHandler<in TEvent> where TEvent : Event
    {
        Task HandleAsync(TEvent @event, CancellationToken ct);
    }
}
