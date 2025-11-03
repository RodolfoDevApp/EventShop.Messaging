using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Messaging.RabbitMQ.Bus;

namespace Messaging.RabbitMQ.Hosting
{
    // [IoC] Este HostedService se registra automáticamente por
    //       AddMessagingRabbitMq(...).
    //
    // [Infra] Su única responsabilidad es decirle al bus:
    //         "ya puedes iniciar los consumers" cuando arranque el host.
    internal sealed class SubscriptionsHostedService : IHostedService
    {
        private readonly RabbitMqEventBus _bus;
        private readonly ILogger<SubscriptionsHostedService> _logger;

        public SubscriptionsHostedService(
            RabbitMqEventBus bus,
            ILogger<SubscriptionsHostedService> logger)
        {
            _bus = bus;
            _logger = logger;
        }

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Starting RabbitMQ subscriptions...");

            try
            {
                await _bus.StartConsumersAsync(cancellationToken);
                _logger.LogInformation("RabbitMQ subscriptions started.");
            }
            catch (Exception ex)
            {
                // En teoría ya no debería lanzar, pero por si acaso.
                _logger.LogError(ex, "RabbitMQ subscriptions failed to start, continuing without consumers.");
            }
        }


        public Task StopAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Stopping RabbitMQ subscriptions...");
            // Cleanup real lo hace Dispose() del bus cuando el host baja.
            return Task.CompletedTask;
        }
    }
}
