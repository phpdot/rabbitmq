<?php

declare(strict_types=1);

/**
 * The transport that carries background events between the relay and the workers. It has a
 * connection of its own, opened when it is first used and closed with it, so it never shares a
 * socket with another coroutine. The application overrides it by binding the same id.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

use function PHPdot\Container\scoped;

use PHPdot\Contracts\Event\PublicationTransportInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Event\RabbitMqPublicationTransport;
use PHPdot\RabbitMQ\Exception\RabbitMQException;
use PHPdot\RabbitMQ\RabbitMQConnection;
use Psr\Container\ContainerInterface;

return [
    PublicationTransportInterface::class => scoped(static function (ContainerInterface $c): PublicationTransportInterface {
        $config = $c->get(RabbitMQConfig::class);
        $tracer = $c->get(TracerInterface::class);

        if (!$config instanceof RabbitMQConfig || !$tracer instanceof TracerInterface) {
            throw new RabbitMQException('The container did not yield the RabbitMQ configuration and a tracer.');
        }

        return new RabbitMqPublicationTransport(
            new RabbitMQConnection($config->withEvents(), $tracer),
            $tracer,
            $config->eventExchange,
            $config->eventQueue,
            RabbitMQConfig::EVENT_KEY,
        );
    }),
];
