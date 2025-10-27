using System;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Messaging.Core.Abstractions;
using Messaging.RabbitMQ.Bus;
using Messaging.RabbitMQ.Hosting;

namespace Messaging.RabbitMQ.DependencyInjection
{
    // [IoC] ESTE es el único entrypoint público que el microservicio
    // va a llamar para habilitar mensajería RabbitMQ.
    //
    // Ejemplo (esto lo usará el microservicio en su capa Infrastructure):
    //
    // services.AddMessagingRabbitMq(options =>
    // {
    //     options.ServiceName = "catalog";
    //     options.HostName    = "rabbitmq";
    //     options.Port        = 5672;
    //     options.UserName    = "guest";
    //     options.Password    = "guest";
    //     options.PrefetchCount = 16;
    //     options.MaxRetryAttempts = 5;
    // });
    //
    // Este método hace TODO el cableo:
    // - Registra RabbitMqOptions usando el Options pattern
    // - Registra RabbitMqEventBus como singleton
    // - Expone IEventBus apuntando a RabbitMqEventBus
    // - Registra SubscriptionsHostedService para levantar consumidores
    //
    // NOTA:
    // - Cada microservicio debe:
    //   (1) Registrar sus IEventHandler<TEvent> propios en el contenedor.
    //   (2) Llamar bus.Subscribe<TEvent,THandler>() al arrancar.
    // - La librería NO intenta descubrir handlers mágicamente.
    //   Eso mantiene DDD limpio y evita acoplar bounded contexts.
    public static class ServiceCollectionExtensions
    {
        public static IServiceCollection AddMessagingRabbitMq(
            this IServiceCollection services,
            Action<RabbitMqOptions> configure)
        {
            // 1. Registrar opciones fuertemente tipadas con Options Pattern.
            //    ValidateOnStart obliga a que ciertos campos críticos estén listos
            //    al boot y no en runtime tardío.
            services.AddOptions<RabbitMqOptions>()
                .Configure(configure)
                .Validate(opt => !string.IsNullOrWhiteSpace(opt.ServiceName),
                          "RabbitMqOptions.ServiceName is required")
                .Validate(opt => !string.IsNullOrWhiteSpace(opt.HostName),
                          "RabbitMqOptions.HostName is required")
                .ValidateOnStart();

            // 2. Registrar el bus como singleton.
            //    DI le inyectará:
            //    - IServiceProvider   (para crear scopes por mensaje)
            //    - IMediator          (para CQRS in-process)
            //    - ILogger<RabbitMqEventBus>
            //    - IOptions<RabbitMqOptions> (con las settings de arriba)
            services.AddSingleton<RabbitMqEventBus>(sp =>
            {
                var mediator = sp.GetRequiredService<IMediator>();
                var logger = sp.GetRequiredService<ILogger<RabbitMqEventBus>>();
                var opts = sp.GetRequiredService<IOptions<RabbitMqOptions>>();

                return new RabbitMqEventBus(
                    serviceProvider: sp,
                    mediator: mediator,
                    logger: logger,
                    optionsMonitor: opts
                );
            });

            // 3. Exponer el puerto limpio IEventBus.
            services.AddSingleton<IEventBus>(sp =>
                sp.GetRequiredService<RabbitMqEventBus>());

            // 4. Registrar el HostedService que inicializa las suscripciones.
            services.AddHostedService<SubscriptionsHostedService>();

            return services;
        }
    }
}
