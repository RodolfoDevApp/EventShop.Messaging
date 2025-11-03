using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using MediatR;
using Messaging.Core.Abstractions;
using Messaging.Core.Primitives;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Messaging.RabbitMQ.Bus
{
    // Se registra como singleton en AddMessagingRabbitMq().
    //
    // Responsabilidades:
    // - Publicar eventos (PublishAsync)
    // - Enrutar comandos in-process (SendCommandAsync via MediatR)
    // - Registrar subscripciones (Subscribe<TEvent,THandler>)
    // - Arrancar consumidores (StartConsumersAsync)
    //
    // Cambios clave respecto a tu versión original:
    //  1. YA NO conecta en el constructor.
    //  2. Usa EnsureConnection() que intenta (re)conectar bajo demanda.
    //  3. Si falla la conexión, loguea y deja la app viva (no lanza excepción fatal).
    //     => Esto evita que tu microservicio truene al arrancar.
    internal sealed class RabbitMqEventBus : IEventBus, IDisposable
    {
        private readonly IServiceProvider _serviceProvider;
        private readonly IMediator _mediator;
        private readonly ILogger<RabbitMqEventBus> _logger;
        private readonly RabbitMqOptions _options;

        // Conexión y canal de publicación
        private IConnection? _connection;
        private IModel? _publishChannel;

        // 1 canal consumidor por tipo de evento suscrito
        private readonly ConcurrentDictionary<Type, IModel> _consumerChannels = new();

        // Mapeo evento -> handler
        private readonly ConcurrentDictionary<Type, Type> _subscriptions = new();

        // Para no redeclarar exchanges cada mensaje
        private volatile bool _topologyEnsured;

        private bool _disposed;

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

            // ❌ ANTES: aquí mismo creabas la conexión y por eso tronaba el microservicio.
            // ✅ AHORA: constructor liviano. No tocamos RabbitMQ todavía.
        }

        // ---------------------------------------------------------------------
        // Infra: nos aseguramos de tener _connection y _publishChannel listos.
        // Si falla la conexión, NO lanzamos excepción. Solo log.
        // ---------------------------------------------------------------------
        private void EnsureConnection()
        {
            if (_connection is { IsOpen: true } &&
                _publishChannel is { IsOpen: true })
            {
                return;
            }

            try
            {
                _logger.LogInformation(
                    "Ensuring RabbitMQ connection to {Host}:{Port} for service {Service}",
                    _options.HostName,
                    _options.Port,
                    _options.ServiceName);

                var factory = new ConnectionFactory
                {
                    HostName = _options.HostName,
                    Port = _options.Port,
                    UserName = _options.UserName,
                    Password = _options.Password,
                    VirtualHost = string.IsNullOrWhiteSpace(_options.VirtualHost)
                        ? "/"
                        : _options.VirtualHost,
                    DispatchConsumersAsync = true,
                    AutomaticRecoveryEnabled = true,
                    TopologyRecoveryEnabled = false
                };

                _connection = factory.CreateConnection($"{_options.ServiceName}-bus");

                _publishChannel = _connection.CreateModel();
                _publishChannel.BasicQos(0, _options.PrefetchCount, false);

                if (_options.PublisherConfirms)
                {
                    _publishChannel.ConfirmSelect();
                }

                _logger.LogInformation(
                    "RabbitMQ connection established for {Service}",
                    _options.ServiceName);

                // Declarar los exchanges base si aún no lo hicimos
                EnsureCoreTopology();
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "RabbitMQ connection FAILED for {Service} at {Host}:{Port}. " +
                    "Will remain degraded and retry lazily.",
                    _options.ServiceName,
                    _options.HostName,
                    _options.Port
                );

                // IMPORTANTE: no relanzamos.
                _connection = null;
                _publishChannel = null;
                _topologyEnsured = false;
            }
        }

        // ---------------------------------------------------------------------
        // IEventBus.Subscribe<TEvent,THandler>
        // ---------------------------------------------------------------------
        public IEventBus Subscribe<TEvent, THandler>()
            where TEvent : Event
            where THandler : IEventHandler<TEvent>
        {
            _subscriptions[typeof(TEvent)] = typeof(THandler);

            _logger.LogInformation(
                "[{Service}] Registered subscription {Event} -> {Handler}",
                _options.ServiceName,
                typeof(TEvent).Name,
                typeof(THandler).Name);

            return this;
        }

        // ---------------------------------------------------------------------
        // IEventBus.SendCommandAsync (CQRS in-process)
        // ---------------------------------------------------------------------
        public Task SendCommandAsync<TCommand>(TCommand command, CancellationToken ct = default)
            where TCommand : Command
        {
            // esto no depende de RabbitMQ en absoluto
            return _mediator.Send(command, ct);
        }

        // ---------------------------------------------------------------------
        // IEventBus.PublishAsync (evento outbox hacia otros servicios)
        // ---------------------------------------------------------------------
        public Task PublishAsync<TEvent>(TEvent @event, CancellationToken ct = default)
            where TEvent : Event
        {
            EnsureConnection();

            if (_publishChannel is not { IsOpen: true })
            {
                _logger.LogWarning(
                    "[{Service}] Skipping publish of {EventType}: RabbitMQ channel not available.",
                    _options.ServiceName,
                    typeof(TEvent).Name
                );

                return Task.CompletedTask;
            }

            EnsureCoreTopology(); // garantiza que los exchanges existen

            var exchange = _options.ResolveExchange();
            var routingKey = ResolveRoutingKey(typeof(TEvent), @event.RoutingKey);

            // 👇 LOG CLAVE
            _logger.LogInformation(
                "[{Service}] RabbitMQ publish: exchange={Exchange} rk={RoutingKey} eventType={EventType} eventRoutingKeyProp={EventRoutingKey}",
                _options.ServiceName,
                exchange,
                routingKey,
                typeof(TEvent).Name,
                @event.RoutingKey
            );

            // Serializamos el evento como JSON UTF8
            var body = JsonSerializer.SerializeToUtf8Bytes(
                @event,
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

            var props = _publishChannel.CreateBasicProperties();
            props.Persistent = true;
            props.MessageId = @event.Id.ToString();
            props.Timestamp = new AmqpTimestamp(@event.OccurredOnUtc.ToUnixTimeSeconds());
            props.Headers ??= new Dictionary<string, object>();
            props.Headers["x-msg-type"] = typeof(TEvent).FullName ?? typeof(TEvent).Name;
            props.Headers["x-retry-count"] = 0;

            if (!string.IsNullOrWhiteSpace(@event.CorrelationId))
                props.CorrelationId = @event.CorrelationId;

            _publishChannel.BasicPublish(
                exchange: exchange,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: props,
                body: body
            );

            if (_options.PublisherConfirms)
            {
                var ok = _publishChannel.WaitForConfirms(_options.PublishConfirmTimeout);
                if (!ok)
                {
                    _logger.LogError(
                        "[{Service}] Publish confirm timeout for {EventType}",
                        _options.ServiceName,
                        typeof(TEvent).Name);
                }
            }

            _logger.LogInformation(
                "[{Service}] Published {EventType} with rk={RoutingKey}",
                _options.ServiceName,
                typeof(TEvent).Name,
                routingKey);

            return Task.CompletedTask;
        }

        // ---------------------------------------------------------------------
        // Arrancar los consumers cuando el host arranca (HostedService)
        // ---------------------------------------------------------------------
        internal Task StartConsumersAsync(CancellationToken ct)
        {
            EnsureConnection();

            if (_connection is not { IsOpen: true })
            {
                _logger.LogWarning(
                    "[{Service}] Consumers NOT started: RabbitMQ connection unavailable.",
                    _options.ServiceName);
                return Task.CompletedTask;
            }

            foreach (var pair in _subscriptions)
            {
                var eventType = pair.Key;
                var handlerType = pair.Value;

                if (_consumerChannels.ContainsKey(eventType))
                    continue; // ya creado

                // Cada tipo de evento obtiene su propio canal de consumo
                var channel = _connection.CreateModel();
                channel.BasicQos(0, _options.PrefetchCount, false);

                // Creamos/aseguramos la topología de colas/bindings para este evento
                StartConsumerFor(eventType, handlerType, channel, ct);

                _consumerChannels[eventType] = channel;
            }

            _logger.LogInformation(
                "[{Service}] Consumers started ({Count} handlers active)",
                _options.ServiceName,
                _subscriptions.Count);

            return Task.CompletedTask;
        }

        // Configura cola principal, cola retry y DLQ para un tipo de evento
        private void StartConsumerFor(
            Type eventType,
            Type handlerType,
            IModel channel,
            CancellationToken ct)
        {
            var mainExchange = _options.ResolveExchange();
            var retryExchange = _options.ResolveRetryExchange();
            var dlxExchange = _options.ResolveDeadLetterExchange();

            // Exchanges durables
            channel.ExchangeDeclare(mainExchange, _options.ExchangeType, durable: true, autoDelete: false);
            channel.ExchangeDeclare(retryExchange, _options.ExchangeType, durable: true, autoDelete: false);
            channel.ExchangeDeclare(dlxExchange, _options.ExchangeType, durable: true, autoDelete: false);

            var routingKey = ResolveRoutingKey(eventType, null);
            var queueName = _options.QueueNameResolver!(eventType, _options.ServiceName);
            var retryQueue = $"{queueName}.retry";

            // Cola principal con DLX que apunta al exchange DLQ
            channel.QueueDeclare(
                queue: queueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object>
                {
                    { "x-dead-letter-exchange",  dlxExchange },
                    { "x-dead-letter-routing-key", routingKey }
                }
            );
            channel.QueueBind(queueName, mainExchange, routingKey);

            // Cola retry con TTL que manda de vuelta a la cola principal
            channel.QueueDeclare(
                queue: retryQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object>
                {
                    { "x-dead-letter-exchange",  mainExchange },
                    { "x-dead-letter-routing-key", routingKey },
                    { "x-message-ttl", _options.RetryDelayMilliseconds }
                }
            );
            channel.QueueBind(retryQueue, retryExchange, routingKey);

            // Consumidor async manual-ack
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
                    _logger.LogError(
                        ex,
                        "[{Service}] Fatal processing {EventType}. NACK (drop).",
                        _options.ServiceName,
                        eventType.Name);

                    // en caso extremo: nack sin requeue
                    channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                }
            };

            channel.BasicConsume(queue: queueName, autoAck: false, consumer: consumer);

            _logger.LogInformation(
                "[{Service}] Subscribed {Event} -> {Handler} (queue {Queue}, rk={RK})",
                _options.ServiceName,
                eventType.Name,
                handlerType.Name,
                queueName,
                routingKey
            );
        }

        // Procesar cada mensaje recibido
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
                    "[{Service}] Could not deserialize {EventType}. ACK drop.",
                    _options.ServiceName,
                    eventType.Name);

                channel.BasicAck(ea.DeliveryTag, multiple: false);
                return;
            }

            try
            {
                using var scope = _serviceProvider.CreateScope();
                var handler = scope.ServiceProvider.GetRequiredService(handlerType);

                var method = handlerType.GetMethod("HandleAsync");
                if (method == null)
                    throw new InvalidOperationException(
                        $"Handler {handlerType.Name} missing HandleAsync(...)");

                var taskObj = method.Invoke(handler, new[] { evtObj, ct }) as Task;
                if (taskObj == null)
                    throw new InvalidOperationException(
                        $"Handler {handlerType.Name} returned null Task");

                await taskObj;

                // OK => ACK
                channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "[{Service}] Error handling {EventType}. Attempt {Attempt}/{MaxAttempts}",
                    _options.ServiceName,
                    eventType.Name,
                    retryCount + 1,
                    _options.MaxRetryAttempts
                );

                // retry o DLQ
                if (retryCount < _options.MaxRetryAttempts)
                {
                    PublishToRetry(eventType, ea, retryCount + 1);
                }
                else
                {
                    PublishToDeadLetter(eventType, ea, retryCount);
                }

                // Siempre ACKeamos el original para que no se quede pegado
                channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
        }

        // Re-publicar a cola retry
        private void PublishToRetry(
            Type eventType,
            BasicDeliverEventArgs ea,
            int nextRetryCount)
        {
            EnsureConnection();
            if (_publishChannel is not { IsOpen: true })
            {
                _logger.LogError(
                    "[{Service}] Can't publish retry for {EventType}: no channel.",
                    _options.ServiceName,
                    eventType.Name);
                return;
            }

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
                var ok = _publishChannel.WaitForConfirms(_options.PublishConfirmTimeout);
                if (!ok)
                {
                    _logger.LogError(
                        "[{Service}] Publish confirm timeout (retry) for {EventType}",
                        _options.ServiceName,
                        eventType.Name);
                }
            }
        }

        // Enviar definitivamente a DLQ
        private void PublishToDeadLetter(
            Type eventType,
            BasicDeliverEventArgs ea,
            int lastRetryCount)
        {
            EnsureConnection();
            if (_publishChannel is not { IsOpen: true })
            {
                _logger.LogError(
                    "[{Service}] Can't publish DLQ for {EventType}: no channel.",
                    _options.ServiceName,
                    eventType.Name);
                return;
            }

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
                var ok = _publishChannel.WaitForConfirms(_options.PublishConfirmTimeout);
                if (!ok)
                {
                    _logger.LogError(
                        "[{Service}] Publish confirm timeout (dlq) for {EventType}",
                        _options.ServiceName,
                        eventType.Name);
                }
            }
        }

        // Asegura que los exchanges base existen
        private void EnsureCoreTopology()
        {
            if (_topologyEnsured)
                return;

            if (_publishChannel is not { IsOpen: true })
                return;

            var mainExchange = _options.ResolveExchange();
            var retryExchange = _options.ResolveRetryExchange();
            var dlqExchange = _options.ResolveDeadLetterExchange();

            _publishChannel.ExchangeDeclare(mainExchange, _options.ExchangeType, durable: true, autoDelete: false);
            _publishChannel.ExchangeDeclare(retryExchange, _options.ExchangeType, durable: true, autoDelete: false);
            _publishChannel.ExchangeDeclare(dlqExchange, _options.ExchangeType, durable: true, autoDelete: false);

            _topologyEnsured = true;
        }

        // Resolver routing key final
        private string ResolveRoutingKey(Type eventType, string? overrideKey)
        {
            if (!string.IsNullOrWhiteSpace(overrideKey))
                return overrideKey!;

            var rk = _options.RoutingKeyResolver?.Invoke(eventType);
            return string.IsNullOrWhiteSpace(rk)
                ? eventType.Name
                : rk!;
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;

            foreach (var ch in _consumerChannels.Values)
            {
                try { ch?.Dispose(); } catch { }
            }

            try { _publishChannel?.Dispose(); } catch { }
            try { _connection?.Dispose(); } catch { }
        }
    }
}
