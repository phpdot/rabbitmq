<?php

declare(strict_types=1);

/**
 * The publication transport carries only the id, and settles every delivery whatever the handler did.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Event;

use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Event\RabbitMqPublicationTransport;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use RuntimeException;

final class RabbitMqPublicationTransportTest extends TestCase
{
    private AMQPChannel&MockObject $channel;

    private RabbitMqPublicationTransport $transport;

    protected function setUp(): void
    {
        $config = new RabbitMQConfig(
            exchanges: ['events' => ['type' => 'direct']],
            queues: ['events.work' => ['bindings' => [['exchange' => 'events', 'routing_key' => 'publication']]]],
        );

        $this->channel = $this->createMock(AMQPChannel::class);

        $connection = new RabbitMQConnection($config, new SilentTracer());
        $reflection = new ReflectionClass($connection);
        $stream = $this->createStub(AMQPStreamConnection::class);
        $stream->method('isConnected')->willReturn(true);
        $reflection->getProperty('connected')->setValue($connection, true);
        $reflection->getProperty('channel')->setValue($connection, $this->channel);
        $reflection->getProperty('connection')->setValue($connection, $stream);

        $this->transport = new RabbitMqPublicationTransport($connection, new SilentTracer(), 'events', 'events.work', 'publication');
    }

    #[Test]
    public function theMessageIsTheIdAndNothingElseWithTheListenersPriority(): void
    {
        $this->channel->expects(self::once())
            ->method('basic_publish')
            ->with(
                self::callback(static fn(AMQPMessage $message): bool => $message->getBody() === 'a1b2c3' && $message->get('priority') === 7),
                'events',
                'publication',
            );

        $this->transport->publish('a1b2c3', 7);
    }

    #[Test]
    public function aPriorityOutsideTheBrokersRangeIsBroughtIntoIt(): void
    {
        $priorities = [];
        $this->channel->expects(self::exactly(2))->method('basic_publish')->willReturnCallback(static function (AMQPMessage $message) use (&$priorities): void {
            $priorities[] = $message->get('priority');
        });

        $this->transport->publish('a', 99);
        $this->transport->publish('b', -3);

        self::assertSame([10, 0], $priorities);
    }

    #[Test]
    public function aDeliveredIdReachesTheHandlerAndIsAcknowledged(): void
    {
        $received = [];
        $this->deliver('a1b2c3');

        $this->channel->expects(self::once())->method('basic_ack')->with('tag-1');
        $this->channel->expects(self::never())->method('basic_publish');

        $this->transport->consume(static function (string $id) use (&$received): void {
            $received[] = $id;
        });

        self::assertSame(['a1b2c3'], $received);
    }

    #[Test]
    public function aHandlerThatThrowsIsStillAcknowledgedAndNeverRetriedOrDeadLettered(): void
    {
        $this->deliver('a1b2c3');

        $this->channel->expects(self::once())->method('basic_ack')->with('tag-1');
        $this->channel->expects(self::never())->method('basic_nack');
        $this->channel->expects(self::never())->method('basic_reject');
        $this->channel->expects(self::never())->method('basic_publish');

        $this->transport->consume(static function (): never {
            throw new RuntimeException('database unreachable');
        });
    }

    private function deliver(string $id): void
    {
        $message = new AMQPMessage($id, ['message_id' => 'm-1']);
        $message->setChannel($this->channel);
        $message->setDeliveryInfo('tag-1', false, 'events', 'publication');

        $handler = null;

        $this->channel->method('basic_consume')->willReturnCallback(
            static function (string $queue, string $tag, bool $noLocal, bool $noAck, bool $exclusive, bool $nowait, callable $callback) use (&$handler): string {
                $handler = $callback;

                return 'consumer-tag';
            },
        );
        $this->channel->method('is_consuming')->willReturnOnConsecutiveCalls(true, false);
        $this->channel->method('wait')->willReturnCallback(static function () use (&$handler, $message): void {
            if ($handler !== null) {
                $handler($message);
            }
        });
    }
}
