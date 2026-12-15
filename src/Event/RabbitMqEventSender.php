<?php

declare(strict_types=1);

/**
 * Publishes a background listener run to the event exchange, whole: the event's type, its id, the listener and the
 * stored event, so the worker needs nothing but the message. The listener's priority rides as the message's.
 *
 * The connection is borrowed from the publisher's pool (`rabbitmq.publish`) when the first run is sent, and goes
 * back when the request's scope ends; nothing is borrowed by a request that sends nothing. A connection the broker
 * hung up on (it restarted) is seen before the run is written, closed and dialled again, so the run is not written
 * into a socket nobody reads.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use PHPdot\Contracts\Event\Publication;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Exception\RabbitMQException;
use PHPdot\RabbitMQ\RabbitMQConnection;
use Psr\Container\ContainerInterface;

final readonly class RabbitMqEventSender implements EventSenderInterface
{
    /**
     * The container entry of the publisher's pooled connection.
     */
    public const string CONNECTION = 'rabbitmq.publish';

    /**
     * @param ContainerInterface $container Lends the pooled connection, in the caller's scope
     * @param string $exchange The event exchange
     */
    public function __construct(
        private ContainerInterface $container,
        private string $exchange,
    ) {}

    public function send(Publication $publication): void
    {
        $connection = $this->container->get(self::CONNECTION);

        if (!$connection instanceof RabbitMQConnection) {
            throw new RabbitMQException('The container did not lend the publisher a RabbitMQ connection.');
        }

        if ($connection->hungUp()) {
            $connection->close();
        }

        $connection->message(EventMessage::encode($publication))
            ->retry(0)
            ->messageId($publication->id)
            ->priority(max(0, min(10, $publication->priority)))
            ->publish($this->exchange, RabbitMQConfig::EVENT_KEY);
    }
}
