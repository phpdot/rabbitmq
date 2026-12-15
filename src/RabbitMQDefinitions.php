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
use PHPdot\Contracts\Database\AfterCommitInterface;
use PHPdot\Contracts\Event\PublicationRecorderInterface;
use PHPdot\Contracts\Event\PublicationTransportInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Package\Definitions;
use PHPdot\Contracts\Package\DefinitionsProviderInterface;
use PHPdot\Contracts\Package\ManifestInterface;
use PHPdot\Pool\ConnectorFactory;

use function PHPdot\Pool\pooled;

use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Event\AfterCommitPublisher;
use PHPdot\RabbitMQ\Event\EventSenderInterface;
use PHPdot\RabbitMQ\Event\RabbitMqEventSender;
use PHPdot\RabbitMQ\Event\RabbitMqPublicationTransport;
use PHPdot\RabbitMQ\Exception\RabbitMQException;
use Psr\Container\ContainerInterface;

#[Definitions]
final class RabbitMQDefinitions implements DefinitionsProviderInterface
{
    /**
     * The outbox's provider: with phpdot/event-outbox installed, events go through its store and this package only
     * carries the ids.
     */
    private const string OUTBOX = 'PHPdot\\EventOutbox\\EventOutboxDefinitions';

    public static function definitions(ConfigurationInterface $config, ManifestInterface $manifest): array
    {
        $direct = class_exists(self::OUTBOX) ? [] : self::publisher($config->dto('rabbitmq', RabbitMQConfig::class));

        return $direct + self::bound();
    }

    /**
     * The publisher after commit, bound when the outbox is not installed to record the runs itself: the dispatcher's
     * recorder, the sender, and the pooled connection the sender borrows inside a request, as database and Redis
     * connections are borrowed.
     *
     * @param RabbitMQConfig $rabbit The broker settings: the publish timeout and the publisher's pool sizing
     *
     * @throws RabbitMQException When phpdot/pool is not installed
     *
     * @return array<string, mixed>
     */
    public static function publisher(RabbitMQConfig $rabbit): array
    {
        if (!function_exists('PHPdot\\Pool\\pooled')) {
            throw new RabbitMQException('phpdot/rabbitmq publishes events from requests over pooled connections: install phpdot/pool, or phpdot/event-outbox to publish from its relay instead.');
        }

        return [
            RabbitMqEventSender::CONNECTION => pooled(RabbitMqEventSender::CONNECTION, new ConnectorFactory(
                $rabbit->publishPoolBlock(),
                static fn(array $block, ContainerInterface $c): RabbitMQConnector => new RabbitMQConnector(self::tracer($c), $rabbit->forPublishing()),
            )),
            EventSenderInterface::class => scoped(static fn(ContainerInterface $c): EventSenderInterface => new RabbitMqEventSender($c, $rabbit->eventExchange)),
            PublicationRecorderInterface::class => scoped(static function (ContainerInterface $c): PublicationRecorderInterface {
                $sender = $c->get(EventSenderInterface::class);
                $tracer = $c->get(TracerInterface::class);
                $commits = $c->has(AfterCommitInterface::class) ? $c->get(AfterCommitInterface::class) : null;

                if (!$sender instanceof EventSenderInterface || !$tracer instanceof TracerInterface) {
                    throw new RabbitMQException('The container did not yield the event sender and a tracer.');
                }

                return new AfterCommitPublisher($sender, $tracer, $commits instanceof AfterCommitInterface ? $commits : null);
            }),
        ];
    }

    /**
     * What the package binds whatever else is installed.
     *
     * @return array<string, mixed>
     */
    private static function bound(): array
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

    /**
     * @throws RabbitMQException When the container yields no tracer
     */
    private static function tracer(ContainerInterface $container): TracerInterface
    {
        $tracer = $container->get(TracerInterface::class);

        return $tracer instanceof TracerInterface ? $tracer : throw new RabbitMQException('The container did not yield a tracer.');
    }
}
