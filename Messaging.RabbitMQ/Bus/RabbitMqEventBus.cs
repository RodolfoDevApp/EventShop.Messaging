using MediatR;
using Messaging.Core.Abstractions;
using Messaging.Core.Primitives;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace Messaging.RabbitMQ.Bus
{
    // [IoC] Se registra como singleton en AddMessagingRabbitMq().
    //
    // [Clean Architecture]
    // Implementa IEventBus (puerto definido en Core),
    // pero usa RabbitMQ.Client (infra) y el contenedor de DI de .NET 8.
    //
    // [CQRS]
    // SendCommandAsync usa IMediator (MediatR 12+), que el microservicio
    // registra en su capa Application para sus CommandHandlers/QueryHandlers. :contentReference[oaicite:9]{index=9}
    //
    // [Resiliencia]
    // - Colas durables
    // - Prefetch para control de flujo
    // - Retries con TTL y DLQ
    // - Publisher confirms
    internal sealed class RabbitMqEventBus : IEventBus, IDisposable
    {
        private readonly IServiceProvider _serviceProvider;
        private readonly IMediator _mediator;
        private readonly ILogger<RabbitMqEventBus> _logger;
        private readonly RabbitMqOptions _options;

        private readonly IConnection _connection;
        private readonly IModel _publishChannel;

        // Map: tipo de evento -> tipo de handler
        private readonly ConcurrentDictionary<Type, Type> _subscriptions = new();

        // Canales consumidores por tipo de evento (uno por TEvent suscrito)
        private readonly ConcurrentDictionary<Type, IModel> _consumerChannels = new();

        private volatile bool _topologyEnsured;

        public RabbitMqEventBus(
            IServiceProvider serviceProvider,
            IMediator mediator,
            ILogger<RabbitMqEventBus> logger,
            IOptions<RabbitMqOptions> optionsMonitor)
        {
            _serviceProvider = serviceProvider;
            _mediator = mediator;
            _logger = logger;
            _options = optionsMonitor.Value;

            var factory = new ConnectionFactory
            {
                HostName = _options.HostName,
                Port = _options.Port,
                UserName = _options.UserName,
                Password = _options.Password,
                VirtualHost = _options.VirtualHost,
                DispatchConsumersAsync = true
            };

            _connection = factory.CreateConnection($"{_options.ServiceName}-bus");
            _publishChannel = _connection.CreateModel();

            if (_options.PublisherConfirms)
            {
                _publishChannel.ConfirmSelect();
            }

            EnsureCoreTopology();
        }

        // [IoC] Cada microservicio llama esto en su arranque para declarar:
        // "si llega TEvent, manéjalo con THandler".
        public IEventBus Subscribe<TEvent, THandler>()
            where TEvent : Event
            where THandler : IEventHandler<TEvent>
        {
            _subscriptions[typeof(TEvent)] = typeof(THandler);
            return this;
        }

        // [CQRS] Comandos internos (no publicamos Commands en RabbitMQ).
        public Task SendCommandAsync<TCommand>(TCommand command, CancellationToken ct = default)
            where TCommand : Command
        {
            return _mediator.Send(command, ct);
        }

        // Publicación de eventos a otros microservicios vía RabbitMQ
        public Task PublishAsync<TEvent>(TEvent @event, CancellationToken ct = default)
            where TEvent : Event
        {
            EnsureCoreTopology();

            var exchange = _options.ResolveExchange();
            var routingKey = ResolveRoutingKey(typeof(TEvent), @event.RoutingKey);

            var body = JsonSerializer.SerializeToUtf8Bytes(
                @event,
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

            var props = _publishChannel.CreateBasicProperties();
            props.Persistent = true;
            props.MessageId = @event.Id.ToString();
            props.Timestamp = new AmqpTimestamp(@event.OccurredOnUtc.ToUnixTimeSeconds());

            if (!string.IsNullOrWhiteSpace(@event.CorrelationId))
                props.CorrelationId = @event.CorrelationId;

            props.Headers ??= new Dictionary<string, object>();
            props.Headers["x-msg-type"] = typeof(TEvent).FullName ?? typeof(TEvent).Name;
            props.Headers["x-retry-count"] = 0;

            _publishChannel.BasicPublish(
                exchange: exchange,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: props,
                body: body
            );

            if (_options.PublisherConfirms)
            {
                var confirmed = _publishChannel.WaitForConfirms(_options.PublishConfirmTimeout);
                if (!confirmed)
                {
                    throw new TimeoutException("Publish confirm timed out.");
                }
            }

            return Task.CompletedTask;
        }

        // [Infra] Llamado por el HostedService interno cuando el proceso arranca.
        // Aquí levantamos los consumers y hacemos el binding de colas.
        internal Task StartConsumersAsync(CancellationToken ct)
        {
            EnsureCoreTopology();

            foreach (var pair in _subscriptions)
            {
                var eventType = pair.Key;
                var handlerType = pair.Value;

                if (_consumerChannels.ContainsKey(eventType))
                    continue; // ya está consumiendo

                var channel = _connection.CreateModel();
                channel.BasicQos(0, _options.PrefetchCount, false);

                var mainExchange = _options.ResolveExchange();
                var retryExchange = _options.ResolveRetryExchange();
                var dlqExchange = _options.ResolveDeadLetterExchange();

                // Exchanges durables
                channel.ExchangeDeclare(mainExchange, _options.ExchangeType, durable: true, autoDelete: false);
                channel.ExchangeDeclare(retryExchange, _options.ExchangeType, durable: true, autoDelete: false);
                channel.ExchangeDeclare(dlqExchange, _options.ExchangeType, durable: true, autoDelete: false);

                var routingKey = ResolveRoutingKey(eventType, null);
                var queueName = _options.QueueNameResolver!(eventType, _options.ServiceName);

                // Cola principal con DLX apuntando al dead-letter exchange
                channel.QueueDeclare(
                    queue: queueName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: new Dictionary<string, object>
                    {
                        { "x-dead-letter-exchange", dlqExchange },
                        { "x-dead-letter-routing-key", routingKey }
                    }
                );
                channel.QueueBind(queueName, mainExchange, routingKey);

                // Cola de retry con TTL:
                // Mensajes que fallaron se publican a este exchange retry,
                // esperan RetryDelayMilliseconds y luego regresan a la cola principal.
                var retryQueue = $"{queueName}.retry";
                channel.QueueDeclare(
                    queue: retryQueue,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: new Dictionary<string, object>
                    {
                        { "x-dead-letter-exchange", mainExchange },
                        { "x-dead-letter-routing-key", routingKey },
                        { "x-message-ttl", _options.RetryDelayMilliseconds }
                    }
                );
                channel.QueueBind(retryQueue, retryExchange, routingKey);

                // Consumer async (manual ack)
                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.Received += async (_, ea) =>
                {
                    try
                    {
                        await HandleDeliveryAsync(
                            eventType,
                            handlerType,
                            channel,
                            ea,
                            ct
                        );
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex,
                            "Fatal processing error for {EventType}. NACK w/out requeue.",
                            eventType.Name);
                        channel.BasicNack(ea.DeliveryTag, false, requeue: false);
                    }
                };

                channel.BasicConsume(queue: queueName, autoAck: false, consumer: consumer);

                _consumerChannels[eventType] = channel;

                _logger.LogInformation(
                    "[{Service}] Subscribed to {Event} -> {Handler}, queue {Queue}, rk={RK}",
                    _options.ServiceName,
                    eventType.Name,
                    handlerType.Name,
                    queueName,
                    routingKey
                );
            }

            return Task.CompletedTask;
        }

        // Procesa cada mensaje que llega de RabbitMQ
        private async Task HandleDeliveryAsync(
            Type eventType,
            Type handlerType,
            IModel channel,
            BasicDeliverEventArgs ea,
            CancellationToken ct)
        {
            var headers = ea.BasicProperties?.Headers ?? new Dictionary<string, object>();
            int retryCount = 0;
            if (headers.TryGetValue("x-retry-count", out var raw))
            {
                retryCount = Convert.ToInt32(raw);
            }

            var payloadJson = Encoding.UTF8.GetString(ea.Body.ToArray());
            var evtObj = JsonSerializer.Deserialize(
                payloadJson,
                eventType,
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

            if (evtObj is null)
            {
                _logger.LogWarning(
                    "Failed to deserialize {EventType}. ACK and drop.",
                    eventType.Name);
                channel.BasicAck(ea.DeliveryTag, multiple: false);
                return;
            }

            try
            {
                using var scope = _serviceProvider.CreateScope();
                var handler = scope.ServiceProvider.GetRequiredService(handlerType);

                // Llamamos IEventHandler<TEvent>.HandleAsync(...)
                var method = handlerType.GetMethod("HandleAsync");
                if (method == null)
                    throw new InvalidOperationException(
                        $"Handler {handlerType.Name} missing HandleAsync");

                var task = (Task?)method.Invoke(handler, new[] { evtObj, ct });
                if (task == null)
                    throw new InvalidOperationException("Handler returned null Task");

                await task;

                // OK → ACK
                channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Error handling {EventType}. Attempt {Attempt}/{MaxAttempts}",
                    eventType.Name,
                    retryCount + 1,
                    _options.MaxRetryAttempts
                );

                if (retryCount < _options.MaxRetryAttempts)
                {
                    PublishToRetry(eventType, ea, retryCount + 1);
                }
                else
                {
                    PublishToDeadLetter(eventType, ea, retryCount);
                }

                // Importante: ACK el original para que no quede pegado
                channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
        }

        // Re-publica el mensaje a la cola de retry (retryExchange)
        private void PublishToRetry(Type eventType, BasicDeliverEventArgs ea, int nextRetryCount)
        {
            var retryExchange = _options.ResolveRetryExchange();
            var routingKey = ResolveRoutingKey(eventType, null);

            var props = _publishChannel.CreateBasicProperties();
            props.Persistent = true;
            props.Headers ??= new Dictionary<string, object>();
            props.Headers["x-retry-count"] = nextRetryCount;
            props.MessageId = ea.BasicProperties?.MessageId;
            props.CorrelationId = ea.BasicProperties?.CorrelationId;

            _publishChannel.BasicPublish(
                exchange: retryExchange,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: props,
                body: ea.Body
            );

            if (_options.PublisherConfirms)
            {
                var confirmed = _publishChannel.WaitForConfirms(_options.PublishConfirmTimeout);
                if (!confirmed)
                    throw new TimeoutException("Publish confirm (retry) timed out.");
            }
        }

        // Manda definitivamente el mensaje a Dead Letter Queue
        private void PublishToDeadLetter(Type eventType, BasicDeliverEventArgs ea, int lastRetryCount)
        {
            var dlxExchange = _options.ResolveDeadLetterExchange();
            var routingKey = ResolveRoutingKey(eventType, null);

            var props = _publishChannel.CreateBasicProperties();
            props.Persistent = true;
            props.Headers ??= new Dictionary<string, object>();
            props.Headers["x-retry-count"] = lastRetryCount;
            props.Headers["x-dead-letter"] = true;
            props.MessageId = ea.BasicProperties?.MessageId;
            props.CorrelationId = ea.BasicProperties?.CorrelationId;

            _publishChannel.BasicPublish(
                exchange: dlxExchange,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: props,
                body: ea.Body
            );

            if (_options.PublisherConfirms)
            {
                var confirmed = _publishChannel.WaitForConfirms(_options.PublishConfirmTimeout);
                if (!confirmed)
                    throw new TimeoutException("Publish confirm (dlq) timed out.");
            }
        }

        // Determina la routing key final para publicar/bindear.
        private string ResolveRoutingKey(Type eventType, string? overrideKey)
        {
            if (!string.IsNullOrWhiteSpace(overrideKey))
                return overrideKey!;

            var key = _options.RoutingKeyResolver?.Invoke(eventType);
            return string.IsNullOrWhiteSpace(key) ? eventType.Name : key!;
        }

        // Crea exchanges base (main / retry / dlq) si aún no existen
        private void EnsureCoreTopology()
        {
            if (_topologyEnsured) return;

            var mainExchange = _options.ResolveExchange();
            var retryExchange = _options.ResolveRetryExchange();
            var dlxExchange = _options.ResolveDeadLetterExchange();

            _publishChannel.ExchangeDeclare(mainExchange, _options.ExchangeType, durable: true, autoDelete: false);
            _publishChannel.ExchangeDeclare(retryExchange, _options.ExchangeType, durable: true, autoDelete: false);
            _publishChannel.ExchangeDeclare(dlxExchange, _options.ExchangeType, durable: true, autoDelete: false);

            _topologyEnsured = true;
        }

        public void Dispose()
        {
            try { _publishChannel?.Dispose(); } catch { }
            try { _connection?.Dispose(); } catch { }

            foreach (var ch in _consumerChannels.Values)
            {
                try { ch.Dispose(); } catch { }
            }
        }
    }
}
