<?php

declare(strict_types=1);

/**
 * The transport the package binds carries ids over a broker on which nothing was declared before.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Integration;

use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PHPdot\Container\ContainerBuilder;
use PHPdot\Container\Scope;
use PHPdot\Container\ScopedContainer;
use PHPdot\Contracts\Event\PublicationTransportInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Exception\ConnectionException;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

#[Group('integration')]
final class EventTransportTest extends TestCase
{
    private RabbitMQConfig $config;

    private RabbitMQConnection $broker;

    protected function setUp(): void
    {
        $name = 'test.events.' . uniqid();
        $this->config = new RabbitMQConfig(
            host: self::env('RABBITMQ_HOST', 'localhost'),
            port: (int) self::env('RABBITMQ_PORT', '5672'),
            username: self::env('RABBITMQ_USER', 'guest'),
            password: self::env('RABBITMQ_PASS', 'guest'),
            timeoutMs: 500,
            maxRetries: 1,
            eventExchange: $name,
            eventQueue: $name . '.work',
        );
        $this->broker = new RabbitMQConnection($this->config, new SilentTracer());

        try {
            $this->broker->connect();
        } catch (ConnectionException $e) {
            self::markTestSkipped('RabbitMQ is not available: ' . $e->getMessage());
        }
    }

    protected function tearDown(): void
    {
        if ($this->broker->isConnected()) {
            $this->broker->getChannel()->queue_delete($this->config->eventQueue);
            $this->broker->getChannel()->exchange_delete($this->config->eventExchange);
            $this->broker->close();
        }
    }

    #[Test]
    public function whatTheRelayPublishesTheWorkerReceivesHighestPriorityFirst(): void
    {
        $relay = $this->transport();
        $relay->publish('later', 1);
        $relay->publish('sooner', 9);
        $received = [];

        try {
            $this->transport()->consume(function (string $id) use (&$received): void {
                $received[] = $id;

                if (count($received) === 2) {
                    $this->broker->getChannel()->queue_delete($this->config->eventQueue);
                }
            });
        } catch (AMQPBasicCancelException) {
        }

        self::assertSame(['sooner', 'later'], $received);
    }

    #[Test]
    public function everyScopeHasATransportOfItsOwn(): void
    {
        self::assertSame(Scope::SCOPED, $this->container()->scope(PublicationTransportInterface::class), 'a socket is never shared by two coroutines');
    }

    private function container(): ScopedContainer
    {
        return new ContainerBuilder()
            ->addDefinitions([RabbitMQConfig::class => $this->config, TracerInterface::class => new SilentTracer()])
            ->addDefinitionsFromFile(dirname(__DIR__, 2) . '/di.php')
            ->build();
    }

    private function transport(): PublicationTransportInterface
    {
        $transport = $this->container()->get(PublicationTransportInterface::class);
        self::assertInstanceOf(PublicationTransportInterface::class, $transport);

        return $transport;
    }

    private static function env(string $name, string $default): string
    {
        $value = getenv($name);

        return is_string($value) && $value !== '' ? $value : $default;
    }
}
