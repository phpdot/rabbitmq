<?php

declare(strict_types=1);

/**
 * The change source hands over one body at a time, settles every delivery, and waits out a lost
 * connection instead of ending.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Cdc;

use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Message\AMQPMessage;
use PHPdot\RabbitMQ\Cdc\RabbitMqChangeSource;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use RuntimeException;

final class RabbitMqChangeSourceTest extends TestCase
{
    private AMQPChannel&MockObject $channel;

    private RabbitMqChangeSource $source;

    /**
     * @var (callable(AMQPMessage): void)|null
     */
    private mixed $deliver = null;

    protected function setUp(): void
    {
        $config = new RabbitMQConfig(
            exchanges: ['changes' => ['type' => 'direct']],
            queues: ['app.changes' => ['bindings' => [['exchange' => 'changes', 'routing_key' => 'row']]]],
            changeQueue: 'app.changes',
        );

        $this->channel = $this->createMock(AMQPChannel::class);
        $this->channel->method('basic_consume')->willReturnCallback(
            function (string $queue, string $tag, bool $noLocal, bool $noAck, bool $exclusive, bool $nowait, callable $callback): string {
                $this->deliver = $callback;

                return 'consumer-tag';
            },
        );

        $connection = new RabbitMQConnection($config, new SilentTracer());
        $reflection = new ReflectionClass($connection);
        $stream = self::createStub(AMQPStreamConnection::class);
        $stream->method('isConnected')->willReturn(true);
        $reflection->getProperty('connected')->setValue($connection, true);
        $reflection->getProperty('channel')->setValue($connection, $this->channel);
        $reflection->getProperty('connection')->setValue($connection, $stream);

        $this->source = new RabbitMqChangeSource($connection, new SilentTracer(), $config, breatheSeconds: 0);
    }

    #[Test]
    public function eachBodyIsHandedOverAndAcknowledgedOneAtATime(): void
    {
        $received = [];

        $this->channel->expects(self::once())->method('basic_qos')->with(0, 1, false);
        $this->channel->method('is_consuming')->willReturnOnConsecutiveCalls(true, true, false);
        $delivered = 0;
        $this->channel->method('wait')->willReturnCallback(function () use (&$delivered): void {
            $delivered++;
            $this->deliver('{"n":' . $delivered . '}', $delivered);
        });
        $acknowledged = [];
        $this->channel->expects(self::exactly(2))->method('basic_ack')->willReturnCallback(static function (int $tag) use (&$acknowledged): void {
            $acknowledged[] = $tag;
        });

        $this->source->consume(static function (string $body) use (&$received): void {
            $received[] = $body;
        });

        self::assertSame(['{"n":1}', '{"n":2}'], $received);
        self::assertSame([1, 2], $acknowledged);
    }

    #[Test]
    public function aHandlerThatThrowsIsStillAcknowledgedAndNeverRetried(): void
    {
        $this->channel->method('is_consuming')->willReturnOnConsecutiveCalls(true, false);
        $this->channel->method('wait')->willReturnCallback(fn() => $this->deliver('{}', 1));

        $this->channel->expects(self::once())->method('basic_ack')->with(1);
        $this->channel->expects(self::never())->method('basic_nack');
        $this->channel->expects(self::never())->method('basic_reject');
        $this->channel->expects(self::never())->method('basic_publish');

        $this->source->consume(static function (): never {
            throw new RuntimeException('listener container is gone');
        });
    }

    #[Test]
    public function aLostConnectionIsWaitedOutAndTheQueueConsumedAgain(): void
    {
        $received = [];
        $waits = 0;

        $this->channel->method('is_consuming')->willReturnOnConsecutiveCalls(true, true, false);
        $this->channel->method('wait')->willReturnCallback(function () use (&$waits): void {
            if (++$waits === 1) {
                throw new AMQPIOException('broken pipe');
            }

            $this->deliver('{"after":"reconnect"}', 9);
        });
        $this->channel->expects(self::exactly(2))->method('basic_consume');
        $this->channel->expects(self::once())->method('basic_ack')->with(9);

        $this->source->consume(static function (string $body) use (&$received): void {
            $received[] = $body;
        });

        self::assertSame(['{"after":"reconnect"}'], $received);
    }

    #[Test]
    public function theSourceEndsWhenTheBrokerEndsTheConsume(): void
    {
        $this->channel->method('is_consuming')->willReturn(false);
        $this->channel->expects(self::once())->method('basic_consume');
        $this->channel->expects(self::never())->method('wait');

        $this->source->consume(static function (): void {});
    }

    #[Test]
    public function aBatchIsWhatHadArrivedAndIsAcknowledgedAtOnce(): void
    {
        $batches = [];
        $tag = 0;

        $this->channel->expects(self::once())->method('basic_qos')->with(0, 3, false);
        $this->channel->method('is_consuming')->willReturnOnConsecutiveCalls(true, true, false);
        $this->channel->method('wait')->willReturnCallback(function (mixed $allowed = null, bool $nonBlocking = false) use (&$tag): void {
            /**
             * Five messages come: the first of each batch is waited for, the rest are already on the line.
             */
            if (!$nonBlocking || $tag < 5) {
                $tag++;
                $this->deliver('{"n":' . $tag . '}', $tag);
            }
        });
        $acknowledged = [];
        $this->channel->expects(self::exactly(2))->method('basic_ack')->willReturnCallback(static function (int $delivery, bool $multiple) use (&$acknowledged): void {
            $acknowledged[] = [$delivery, $multiple];
        });

        $this->source->consumeBatches(static function (array $bodies) use (&$batches): void {
            $batches[] = $bodies;
        }, 3);

        self::assertSame([['{"n":1}', '{"n":2}', '{"n":3}'], ['{"n":4}', '{"n":5}']], $batches, 'never more than the largest batch, never waiting to grow');
        self::assertSame([[3, true], [5, true]], $acknowledged, 'each batch settled by one acknowledgement of its last message');
    }

    #[Test]
    public function aBatchWhoseHandlerThrowsIsStillAcknowledged(): void
    {
        $this->channel->method('is_consuming')->willReturnOnConsecutiveCalls(true, false);
        $delivered = false;
        $this->channel->method('wait')->willReturnCallback(function () use (&$delivered): void {
            if (!$delivered) {
                $delivered = true;
                $this->deliver('{}', 1);
            }
        });
        $this->channel->expects(self::once())->method('basic_ack')->with(1, true);
        $this->channel->expects(self::never())->method('basic_nack');

        $this->source->consumeBatches(static function (): never {
            throw new RuntimeException('listener container is gone');
        }, 10);
    }

    private function deliver(string $body, int $tag): void
    {
        $message = new AMQPMessage($body, ['message_id' => 'm-' . $tag]);
        $message->setChannel($this->channel);
        $message->setDeliveryInfo($tag, false, 'changes', 'row');

        self::assertNotNull($this->deliver);
        ($this->deliver)($message);
    }
}
