<?php

declare(strict_types=1);

namespace PHPdot\RabbitMQ\Tests\Integration;

use PhpAmqpLib\Message\AMQPMessage;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Exception\ConnectionException;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\RabbitMQConnector;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

/**
 * A pooled connection whose borrower left state on its channel is refused, so the pool opens a fresh one.
 */
#[Group('integration')]
final class ConnectorResetTest extends TestCase
{
    private RabbitMQConnector $connector;

    private RabbitMQConnection $connection;

    protected function setUp(): void
    {
        $config = new RabbitMQConfig(
            host: self::env('RABBITMQ_HOST', 'localhost'),
            port: (int) self::env('RABBITMQ_PORT', '5672'),
            username: self::env('RABBITMQ_USER', 'guest'),
            password: self::env('RABBITMQ_PASS', 'guest'),
            timeoutMs: 500,
            maxRetries: 1,
        );

        $this->connector = new RabbitMQConnector(new SilentTracer(), $config);

        try {
            $connection = $this->connector->connect();
        } catch (ConnectionException $e) {
            self::markTestSkipped('RabbitMQ is not available: ' . $e->getMessage());
        }

        self::assertInstanceOf(RabbitMQConnection::class, $connection);
        $this->connection = $connection;
    }

    protected function tearDown(): void
    {
        if (isset($this->connection)) {
            $this->connector->close($this->connection);
        }
    }

    #[Test]
    public function a_connection_its_borrower_only_published_on_is_kept(): void
    {
        $this->connection->getChannel()->basic_publish(new AMQPMessage('x'), '', 'phpdot.nowhere.' . uniqid());

        self::assertTrue($this->connector->reset($this->connection));
    }

    #[Test]
    public function a_connection_left_consuming_is_refused(): void
    {
        $channel = $this->connection->getChannel();
        $queue = 'phpdot.reset.' . uniqid();
        $channel->queue_declare($queue, false, false, true, true);
        $channel->basic_consume($queue, '', false, true, false, false, static function (): void {});

        self::assertFalse($this->connector->reset($this->connection));
    }

    #[Test]
    public function a_connection_whose_channel_was_closed_is_refused(): void
    {
        $this->connection->getChannel()->close();

        self::assertFalse($this->connector->reset($this->connection));
    }

    #[Test]
    public function a_closed_connection_is_refused(): void
    {
        $this->connection->close();

        self::assertFalse($this->connector->reset($this->connection));
    }

    private static function env(string $name, string $default): string
    {
        $value = getenv($name);

        return $value === false || $value === '' ? $default : $value;
    }
}
