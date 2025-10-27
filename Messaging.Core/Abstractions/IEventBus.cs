using Messaging.Core.Primitives;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Messaging.Core.Abstractions
{
    // [Clean Architecture] Puerto de mensajería.
    // Application conoce este puerto, pero NO conoce RabbitMQ.
    // Infraestructura provee la implementación concreta.
    //
    // [CQRS]
    // - PublishAsync: publica Events para otros servicios.
    // - SendCommandAsync: manda Commands internamente via MediatR.
    //
    // - Subscribe<TEvent,THandler>: runtime wiring para decir
    //   "cuando llegue este evento, llama este handler".
    public interface IEventBus
    {
        Task PublishAsync<TEvent>(TEvent @event, CancellationToken ct = default)
            where TEvent : Event;

        IEventBus Subscribe<TEvent, THandler>()
            where TEvent : Event
            where THandler : IEventHandler<TEvent>;

        Task SendCommandAsync<TCommand>(TCommand command, CancellationToken ct = default)
            where TCommand : Command;
    }
}
