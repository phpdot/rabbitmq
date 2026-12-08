<?php

declare(strict_types=1);

/**
 * Carries publication ids from the event relay to the workers over RabbitMQ.
 *
 * The message is the id and nothing else. A delivered id is always acknowledged once the
 * handler returns — even when the handler throws — because the outcome of a publication is
 * recorded in its store: there is no retry and no dead letter on this path, or two counters
 * would disagree about how often a listener was tried.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use PHPdot\Contracts\Event\PublicationTransportInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Message;
use PHPdot\RabbitMQ\RabbitMQConnection;
use Throwable;

final readonly class RabbitMqPublicationTransport implements PublicationTransportInterface
{
    /**
     * @param RabbitMQConnection $connection The broker connection
     * @param TracerInterface $tracer Logs a handler that threw
     * @param string $exchange The exchange ids are published to
     * @param string $queue The queue workers consume
     * @param string $routingKey The routing key that binds the queue to the exchange
     * @param int $prefetch How many ids a worker holds at once
     */
    public function __construct(
        private RabbitMQConnection $connection,
        private TracerInterface $tracer,
        private string $exchange,
        private string $queue,
        private string $routingKey = '',
        private int $prefetch = 1,
    ) {}

    public function publish(string $publicationId, int $priority = 0): void
    {
        $this->connection->message($publicationId)
            ->retry(0)
            ->priority(max(0, min(10, $priority)))
            ->publish($this->exchange, $this->routingKey);
    }

    public function consume(callable $handler): void
    {
        $this->connection->consume($this->queue)
            ->prefetch($this->prefetch)
            ->execute(function (Message $message) use ($handler): TaskStatus {
                try {
                    $handler($message->body());
                } catch (Throwable $failure) {
                    $this->tracer->channel('queue')->error('event.publication_handler_threw', [
                        'queue' => $this->queue,
                        'publication' => $message->body(),
                        'exception' => $failure::class,
                        'message' => $failure->getMessage(),
                    ]);
                }

                return TaskStatus::SUCCESS;
            });
    }
}
