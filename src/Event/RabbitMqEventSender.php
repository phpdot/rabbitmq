<?php

declare(strict_types=1);

/**
 * Publishes a background listener run to the event exchange, whole: the event's type, its id, the listener and the
 * stored event, so the worker needs nothing but the message. The listener's priority rides as the message's.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use PHPdot\Contracts\Event\Publication;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\RabbitMQConnection;

final readonly class RabbitMqEventSender implements EventSenderInterface
{
    public function __construct(
        private RabbitMQConnection $connection,
        private string $exchange,
    ) {}

    public function send(Publication $publication): void
    {
        $this->connection->message(EventMessage::encode($publication))
            ->retry(0)
            ->messageId($publication->id)
            ->priority(max(0, min(10, $publication->priority)))
            ->publish($this->exchange, RabbitMQConfig::EVENT_KEY);
    }
}
