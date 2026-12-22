<?php

declare(strict_types=1);

/**
 * Database changes read from a queue, in the order the queue holds them: one message at a time,
 * or in batches of what had already arrived.
 *
 * A delivered message is always acknowledged once its handler returns, even when it throws —
 * a change is best effort and never retried; a batch is acknowledged at once, after its handler. A lost connection is waited out and the queue
 * consumed again; the source ends only when the broker ends the consume.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Cdc;

use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPRuntimeException;
use PhpAmqpLib\Message\AMQPMessage;
use PHPdot\Container\Attribute\Binds;
use PHPdot\Container\Attribute\Scoped;
use PHPdot\Contracts\Cdc\ChangeBatchSourceInterface;
use PHPdot\Contracts\Cdc\ChangeSourceInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Exception\ConnectionException;
use PHPdot\RabbitMQ\Message;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\Topology\TopologyManager;
use Throwable;

#[Scoped]
#[Binds(ChangeSourceInterface::class)]
#[Binds(ChangeBatchSourceInterface::class)]
final readonly class RabbitMqChangeSource implements ChangeBatchSourceInterface
{
    /**
     * @param RabbitMQConnection $connection The broker connection
     * @param TracerInterface $tracer Logs a lost connection and a handler that threw
     * @param RabbitMQConfig $config Names the queue the changes arrive on (changeQueue)
     * @param int $breatheSeconds Seconds to wait before consuming again after the connection was lost
     */
    public function __construct(
        private RabbitMQConnection $connection,
        private TracerInterface $tracer,
        private RabbitMQConfig $config,
        private int $breatheSeconds = 2,
    ) {}

    public function consume(callable $handler): void
    {
        do {
            try {
                $this->connection->consume($this->config->changeQueue)->prefetch(1)->execute(
                    function (Message $message) use ($handler): TaskStatus {
                        try {
                            $handler($message->body());
                        } catch (Throwable $failure) {
                            $this->tracer->channel('queue')->error('cdc.change_handler_threw', [
                                'queue' => $this->config->changeQueue,
                                'exception' => $failure::class,
                                'message' => $failure->getMessage(),
                            ]);
                        }

                        return TaskStatus::SUCCESS;
                    },
                );
                $lost = false;
            } catch (ConnectionException|AMQPRuntimeException|AMQPIOException $failure) {
                $lost = true;
                $this->tracer->channel('queue')->warning('cdc.connection_lost', [
                    'queue' => $this->config->changeQueue,
                    'exception' => $failure::class,
                    'message' => $failure->getMessage(),
                    'again_in_seconds' => $this->breatheSeconds,
                ]);

                if ($this->breatheSeconds > 0) {
                    sleep($this->breatheSeconds);
                }
            }
        } while ($lost);
    }

    /**
     * Every message the broker has delivered (up to `$most`, its prefetch) is gathered without
     * waiting for more, handed over as one batch, then acknowledged at once. The first message of a
     * batch is waited for; the rest are only those already on the line.
     */
    public function consumeBatches(callable $handler, int $most): void
    {
        $most = max(1, $most);

        do {
            try {
                $this->connection->ensureConnected();
                $channel = $this->connection->getChannel();
                new TopologyManager($this->config, $this->tracer)->prepareForConsume($this->config->changeQueue, $channel);
                $channel->basic_qos(0, $most, false);

                /**
                 * @var list<AMQPMessage> $arrived
                 */
                $arrived = [];
                $channel->basic_consume($this->config->changeQueue, '', false, false, false, false, static function (AMQPMessage $message) use (&$arrived): void {
                    $arrived[] = $message;
                });

                while ($channel->is_consuming()) {
                    if ($arrived === []) {
                        $channel->wait();
                    }

                    do {
                        $before = count($arrived);
                        $channel->wait(null, true);
                    } while (count($arrived) > $before && count($arrived) < $most);

                    $batch = $arrived;
                    $arrived = [];

                    if ($batch === []) {
                        continue;
                    }

                    try {
                        $handler(array_map(static fn(AMQPMessage $message): string => $message->getBody(), $batch));
                    } catch (Throwable $failure) {
                        $this->tracer->channel('queue')->error('cdc.change_handler_threw', [
                            'queue' => $this->config->changeQueue,
                            'messages' => count($batch),
                            'exception' => $failure::class,
                            'message' => $failure->getMessage(),
                        ]);
                    }

                    $channel->basic_ack($batch[count($batch) - 1]->getDeliveryTag(), true);
                }

                $lost = false;
            } catch (ConnectionException|AMQPRuntimeException|AMQPIOException $failure) {
                $lost = true;
                $this->tracer->channel('queue')->warning('cdc.connection_lost', [
                    'queue' => $this->config->changeQueue,
                    'exception' => $failure::class,
                    'message' => $failure->getMessage(),
                    'again_in_seconds' => $this->breatheSeconds,
                ]);

                if ($this->breatheSeconds > 0) {
                    sleep($this->breatheSeconds);
                }
            }
        } while ($lost);
    }
}
