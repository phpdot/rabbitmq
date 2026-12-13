<?php

declare(strict_types=1);

/**
 * The outbox's transport: publications go to the events exchange over a connection of their own, one per
 * long-running process (RabbitMQ is not pooled: nothing in a request talks to it).
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ;

use function PHPdot\Container\scoped;

use PHPdot\Contracts\Config\ConfigurationInterface;
use PHPdot\Contracts\Event\PublicationTransportInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Package\Definitions;
use PHPdot\Contracts\Package\DefinitionsProviderInterface;
use PHPdot\Contracts\Package\ManifestInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Event\RabbitMqPublicationTransport;
use PHPdot\RabbitMQ\Exception\RabbitMQException;
use Psr\Container\ContainerInterface;

#[Definitions]
final class RabbitMQDefinitions implements DefinitionsProviderInterface
{
    public static function definitions(ConfigurationInterface $config, ManifestInterface $manifest): array
    {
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
    }
}
