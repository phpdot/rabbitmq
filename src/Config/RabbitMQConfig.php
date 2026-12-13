<?php

declare(strict_types=1);

/**
 * RabbitMQConfig
 *
 * Immutable value object holding all RabbitMQ connection settings,
 * exchange definitions, and queue definitions.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Config;

use PHPdot\Container\Attribute\Config;
use SensitiveParameter;

#[Config('rabbitmq')]
final readonly class RabbitMQConfig
{
    /** The routing key that binds the event queue to the event exchange. */
    public const string EVENT_KEY = 'publication';

    /**
     * Creates a new connection configuration.
     *
     * @param string $host The RabbitMQ server hostname
     * @param int $port The RabbitMQ server port
     * @param string $username The authentication username
     * @param string $password The authentication password
     * @param string $vhost The virtual host
     * @param int $timeoutMs The connection timeout in milliseconds
     * @param int $maxRetries The maximum number of reconnection attempts
     * @param int $retryDelayMs The base delay between retries in milliseconds
     * @param array<string, array<string, mixed>> $exchanges Exchange definitions keyed by name
     * @param array<string, array<string, mixed>> $queues Queue definitions keyed by name
     * @param string $eventExchange The exchange the ids of background events are published to; applications sharing a virtual host each need their own
     * @param string $eventQueue The queue the workers of background events consume; applications sharing a virtual host each need their own
     * @param string $changeQueue The queue the database's row changes arrive on, read by cdc:drain
     */
    public function __construct(
        public string $host = 'localhost',
        public int $port = 5672,
        public string $username = 'guest',
        #[SensitiveParameter]
        public string $password = 'guest',
        public string $vhost = '/',
        public int $timeoutMs = 3000,
        public int $maxRetries = 3,
        public int $retryDelayMs = 1000,
        public array $exchanges = [],
        public array $queues = [],
        public string $eventExchange = 'events',
        public string $eventQueue = 'events.work',
        public string $changeQueue = 'changes',
    ) {}

    /**
     * The same settings with the exchange and the queue of background events among the
     * definitions, unless the application defines them itself.
     */
    public function withEvents(): self
    {
        return clone($this, [
            'exchanges' => $this->exchanges + [$this->eventExchange => ['type' => 'direct', 'durable' => true]],
            'queues' => $this->queues + [$this->eventQueue => [
                'bindings' => [['exchange' => $this->eventExchange, 'routing_key' => self::EVENT_KEY]],
                'durable' => true,
                'arguments' => ['x-queue-type' => 'classic', 'x-max-priority' => 10],
            ]],
        ]);
    }
}
