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
        return self::recorder(class_exists(self::OUTBOX)) + self::bound();
    }

    /**
     * The dispatcher's recorder: this package's publisher after commit, unless the outbox is installed and records
     * them itself.
     *
     * @param bool $outboxInstalled Whether phpdot/event-outbox is installed
     *
     * @return array<string, mixed>
     */
    public static function recorder(bool $outboxInstalled): array
    {
        return $outboxInstalled ? [] : [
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
            EventSenderInterface::class => scoped(static function (ContainerInterface $c): EventSenderInterface {
                $config = $c->get(RabbitMQConfig::class);
                $tracer = $c->get(TracerInterface::class);

                if (!$config instanceof RabbitMQConfig || !$tracer instanceof TracerInterface) {
                    throw new RabbitMQException('The container did not yield the RabbitMQ configuration and a tracer.');
                }

                return new RabbitMqEventSender(new RabbitMQConnection($config->withEvents(), $tracer), $config->eventExchange);
            }),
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
