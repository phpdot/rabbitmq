<?php

declare(strict_types=1);

/**
 * Background events straight through the broker: sent after the commit, run by the worker, a failed run waiting in
 * the dead-letter queue.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Integration;

use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PhpAmqpLib\Message\AMQPMessage;
use PHPdot\Config\Configuration;
use PHPdot\Container\ContainerBuilder;
use PHPdot\Container\Scope;
use PHPdot\Container\ScopedContainer;
use PHPdot\Contracts\Event\Envelope;
use PHPdot\Contracts\Event\Publication;
use PHPdot\Contracts\Event\PublicationRecorderInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Event\EventSerializer;
use PHPdot\Event\ListenerProvider;
use PHPdot\Package\PackageManager;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Enum\ReplayAction;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Event\AfterCommitPublisher;
use PHPdot\RabbitMQ\Event\EventConsumer;
use PHPdot\RabbitMQ\Event\EventSenderInterface;
use PHPdot\RabbitMQ\Exception\ConnectionException;
use PHPdot\RabbitMQ\Message;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\RabbitMQDefinitions;
use PHPdot\RabbitMQ\Replayer;
use PHPdot\RabbitMQ\Tests\Support\CountingListener;
use PHPdot\RabbitMQ\Tests\Support\FakeCommits;
use PHPdot\RabbitMQ\Tests\Support\OrderPlaced;
use PHPdot\RabbitMQ\Tests\Support\Services;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPdot\RabbitMQ\Topology\TopologyManager;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use RuntimeException;

#[Group('integration')]
final class AfterCommitEventsTest extends TestCase
{
    private RabbitMQConfig $config;

    private RabbitMQConnection $broker;

    private CountingListener $listener;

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
            eventDeadQueue: $name . '.dead',
        );
        $this->broker = new RabbitMQConnection($this->config->withEvents(), new SilentTracer());
        $this->listener = new CountingListener();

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
            $this->broker->getChannel()->queue_delete($this->config->eventDeadQueue);
            $this->broker->getChannel()->exchange_delete($this->config->eventExchange);
            $this->broker->close();
        }
    }

    #[Test]
    public function aRunSentAfterTheCommitIsRunByTheWorker(): void
    {
        $event = new OrderPlaced(new Envelope('event-1', '2026-12-15T10:00:00Z', null, null, ''), 'o-1');
        $commits = new FakeCommits();
        new AfterCommitPublisher($this->sender(), new SilentTracer(), $commits)->record([$this->listenerRun($event)]);
        $commits->commit();

        self::assertSame([TaskStatus::SUCCESS], $this->consumeOne());
        self::assertEquals([$event], $this->listener->heard);
    }

    #[Test]
    public function aRunWhoseListenerFailsWaitsInTheDeadLetterQueueWithItsReasonAndIsReplayed(): void
    {
        $this->listener->fails = new RuntimeException('the mail server is down');
        $run = Publication::pending('event-2', OrderPlaced::class, CountingListener::class, new EventSerializer(null)->serialize(new OrderPlaced(new Envelope('event-2', '2026-12-15T10:00:00Z', null, null, ''), 'o-2')), 7);
        new AfterCommitPublisher($this->sender(), new SilentTracer())->record([$run]);

        self::assertSame([TaskStatus::DEAD], $this->consumeOne());

        $dead = $this->broker->getChannel()->basic_get($this->config->eventDeadQueue);
        self::assertInstanceOf(AMQPMessage::class, $dead, 'kept, to be seen and replayed');
        self::assertStringContainsString('"event_id":"event-2"', $dead->getBody());
        self::assertSame('the mail server is down', Message::fromAMQP($dead, $this->config->eventDeadQueue)->headers()['x-failed-reason'] ?? null);
        self::assertSame(7, $dead->get('priority'), 'a replayed run keeps its priority');
        $dead->nack(true);

        $events = $this->config->withEvents();
        $replayed = new Replayer($this->config->eventDeadQueue, $this->broker, new TopologyManager($events, new SilentTracer()), new SilentTracer())
            ->execute(static fn(): ReplayAction => ReplayAction::REPLAY);
        $this->listener->fails = null;

        self::assertSame(1, $replayed->replayed);
        self::assertSame([TaskStatus::SUCCESS], $this->consumeOne(), 'back on the work queue, and run');
        self::assertCount(1, $this->listener->heard);
    }

    #[Test]
    public function withoutTheOutboxTheDispatcherPublishesAfterCommitAndWithItTheOutboxRecords(): void
    {
        $container = $this->container(false);

        self::assertInstanceOf(AfterCommitPublisher::class, $container->get(PublicationRecorderInterface::class));
        self::assertSame(Scope::SCOPED, $container->scope(PublicationRecorderInterface::class), 'it waits for the scope\'s own connection');
        self::assertFalse($this->container(true)->has(PublicationRecorderInterface::class));
    }

    /**
     * @return list<TaskStatus>
     */
    private function consumeOne(): array
    {
        $consumer = new EventConsumer(new EventSerializer(null), $this->listeners(), new Services([CountingListener::class => $this->listener]), new SilentTracer());
        $statuses = [];

        try {
            $this->broker->consume($this->config->eventQueue)->execute(function (Message $message) use ($consumer, &$statuses): TaskStatus {
                $channel = $this->broker->getChannel();

                foreach (array_keys($channel->callbacks) as $tag) {
                    $channel->basic_cancel((string) $tag);
                }

                $statuses[] = TaskStatus::DEAD;
                $consumer->run($message->body());
                $statuses = [TaskStatus::SUCCESS];

                return TaskStatus::SUCCESS;
            });
        } catch (AMQPBasicCancelException) {
        }

        return $statuses;
    }

    private function listeners(): ListenerProvider
    {
        $listeners = new ListenerProvider();
        $listeners->addListener(OrderPlaced::class, CountingListener::class, async: true);

        return $listeners;
    }

    private function listenerRun(OrderPlaced $event): Publication
    {
        return Publication::pending($event->envelope->event_id, $event::class, CountingListener::class, new EventSerializer(null)->serialize($event));
    }

    private function sender(): EventSenderInterface
    {
        $sender = $this->container(false)->get(EventSenderInterface::class);
        self::assertInstanceOf(EventSenderInterface::class, $sender);

        return $sender;
    }

    private function container(bool $outboxInstalled): ScopedContainer
    {
        $dir = sys_get_temp_dir() . '/phpdot_rabbitmq_definitions_' . uniqid();
        mkdir($dir);

        try {
            $definitions = RabbitMQDefinitions::definitions(new Configuration($dir), new PackageManager($dir)->loadedManifest());
        } finally {
            rmdir($dir);
        }

        unset($definitions[PublicationRecorderInterface::class]);

        return new ContainerBuilder()
            ->addDefinitions([RabbitMQConfig::class => $this->config, TracerInterface::class => new SilentTracer()])
            ->addDefinitions(RabbitMQDefinitions::recorder($outboxInstalled) + $definitions)
            ->build();
    }

    private static function env(string $name, string $default): string
    {
        $value = getenv($name);

        return is_string($value) && $value !== '' ? $value : $default;
    }
}
