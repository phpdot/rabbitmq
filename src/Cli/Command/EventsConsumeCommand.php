<?php

declare(strict_types=1);

/**
 * `events:consume`: runs background listeners as their runs arrive on the event queue, until stopped. A run whose
 * listener fails is thrown to the consumer, which dead-letters it with the failure's words as `x-failed-reason`
 * (`rabbitmq:peek`, `rabbitmq:replay`).
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Cli\Command;

use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Event\EventConsumer;
use PHPdot\RabbitMQ\Message;
use PHPdot\RabbitMQ\RabbitMQConnection;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;

#[AsCommand(name: 'events:consume', description: 'Run background listeners as their events arrive from the broker; a failure goes to the dead-letter queue. Runs until stopped.')]
final class EventsConsumeCommand extends Command
{
    public function __construct(
        private readonly RabbitMQConfig $config,
        private readonly TracerInterface $tracer,
        private readonly EventConsumer $consumer,
    ) {
        parent::__construct();
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $output->writeln(sprintf('<comment>consuming %s; failures go to %s</comment>', $this->config->eventQueue, $this->config->eventDeadQueue));

        new RabbitMQConnection($this->config->withEvents(), $this->tracer)
            ->consume($this->config->eventQueue)
            ->prefetch(1)
            ->execute(function (Message $message) use ($output): TaskStatus {
                $this->consumer->run($message->body());

                if ($output->isVerbose()) {
                    $output->writeln(sprintf('%s done', $message->messageId()));
                }

                return TaskStatus::SUCCESS;
            });

        return self::SUCCESS;
    }
}
