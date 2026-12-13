<?php

declare(strict_types=1);

/**
 * Database changes read from a queue: one message at a time, in the order the queue holds them.
 *
 * A delivered message is always acknowledged once its handler returns, even when it throws —
 * a change is best effort and never retried. A lost connection is waited out and the queue
 * consumed again; the source ends only when the broker ends the consume.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Cdc;

use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPRuntimeException;
use PHPdot\Container\Attribute\Binds;
use PHPdot\Container\Attribute\Scoped;
use PHPdot\Contracts\Cdc\ChangeSourceInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Exception\ConnectionException;
use PHPdot\RabbitMQ\Message;
use PHPdot\RabbitMQ\RabbitMQConnection;
use Throwable;

#[Scoped]
#[Binds(ChangeSourceInterface::class)]
final readonly class RabbitMqChangeSource implements ChangeSourceInterface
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
}
