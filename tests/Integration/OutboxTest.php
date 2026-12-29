<?php

declare(strict_types=1);

/**
 * phpdot/event-outbox over this package's transport, wired from the two providers: what a transaction recorded is
 * relayed through the broker and run by a worker, tried again when it fails, and never sent when the transaction was
 * rolled back.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Integration;

use Closure;
use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PHPdot\Config\Configuration;
use PHPdot\Container\ContainerBuilder;

use function PHPdot\Container\singleton;

use PHPdot\Contracts\Event\Envelope;
use PHPdot\Contracts\Event\EventSerializerInterface;
use PHPdot\Contracts\Event\PublicationStoreInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Database\Connection\Sqlite\SqliteConfig;
use PHPdot\Database\DatabaseConnection;
use PHPdot\Database\Migration\Migration;
use PHPdot\Event\EventDispatcher;
use PHPdot\Event\EventSerializer;
use PHPdot\Event\ListenerProvider;
use PHPdot\EventOutbox\Cli\RelayCommand;
use PHPdot\EventOutbox\Cli\WorkCommand;
use PHPdot\EventOutbox\Config\EventOutboxConfig;
use PHPdot\EventOutbox\EventOutboxDefinitions;
use PHPdot\EventOutbox\Store\OutboxMigration;
use PHPdot\Package\PackageManager;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Exception\ConnectionException;
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\RabbitMQDefinitions;
use PHPdot\RabbitMQ\Tests\Support\OrderPlaced;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Container\ContainerInterface;
use RuntimeException;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;

#[Group('integration')]
final class OutboxTest extends TestCase
{
    private const string LISTENER = 'the listener';

    private RabbitMQConfig $config;

    private RabbitMQConnection $broker;

    private DatabaseConnection $database;

    /**
     * @var list<string> The orders the listener was given
     */
    private array $heard = [];

    private int $failures = 0;

    protected function setUp(): void
    {
        $name = 'test.outbox.' . uniqid();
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

        $this->database = new DatabaseConnection(new SqliteConfig(database: ':memory:'));
        $this->migrate();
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
    public function whatATransactionRecordedIsRunOnceByAWorker(): void
    {
        $this->database->transaction(fn(): object => $this->place('order-1'));

        self::assertSame([], $this->heard, 'never during the request');
        self::assertStringContainsString('Relayed 1.', $this->relay());
        $this->work();

        self::assertSame(['order-1'], $this->heard);
        self::assertSame(['completed' => 1], $this->counts());
        self::assertStringContainsString('Relayed 0.', $this->relay());
    }

    #[Test]
    public function aRunThatFailedIsRelayedAndTriedAgain(): void
    {
        $this->failures = 1;
        $this->database->transaction(fn(): object => $this->place('order-1'));

        $this->relay();
        $this->work();

        self::assertSame([], $this->heard);
        self::assertSame(['pending' => 1], $this->counts(), 'the store says what became of it, not the broker');

        self::assertStringContainsString('Relayed 1.', $this->relay());
        $this->work();

        self::assertSame(['order-1'], $this->heard);
        self::assertSame(['completed' => 1], $this->counts());
    }

    #[Test]
    public function whatWasRolledBackIsNeverSent(): void
    {
        try {
            $this->database->transaction(function (): never {
                $this->place('order-1');

                throw new RuntimeException('rolled back');
            });
        } catch (RuntimeException) {
        }

        self::assertStringContainsString('Relayed 0.', $this->relay());
        self::assertSame([], $this->counts());
    }

    private function place(string $order): object
    {
        return $this->entry(EventDispatcher::class)->dispatch(new OrderPlaced(Envelope::seal('2026-12-15T10:00:00Z', null, null, ''), $order));
    }

    private function relay(): string
    {
        return $this->console(RelayCommand::class);
    }

    /**
     * A worker runs until it is stopped; the listener stops this one by taking its queue away.
     */
    private function work(): void
    {
        try {
            $this->console(WorkCommand::class);
            self::fail('the worker ended by itself');
        } catch (AMQPBasicCancelException) {
        }
    }

    /**
     * Each command in a container of its own, as each is a process of its own: only the database and the broker join them.
     *
     * @param class-string<Command> $command
     */
    private function console(string $command): string
    {
        $output = new BufferedOutput();
        self::assertSame(Command::SUCCESS, $this->entry($command)->run(new ArrayInput([]), $output));

        return $output->fetch();
    }

    /**
     * @return array<string, int> How many publications there are in each state that has any
     */
    private function counts(): array
    {
        return array_filter($this->entry(PublicationStoreInterface::class)->counts(), static fn(int $many): bool => $many > 0);
    }

    /**
     * @template T of object
     *
     * @param class-string<T> $type
     *
     * @return T
     */
    private function entry(string $type): object
    {
        $entry = $this->container()->get($type);
        self::assertInstanceOf($type, $entry);

        return $entry;
    }

    private function container(): ContainerInterface
    {
        $dir = sys_get_temp_dir() . '/phpdot_rabbitmq_outbox_' . uniqid();
        mkdir($dir);
        file_put_contents($dir . '/event-outbox.php', '<?php return ' . var_export(['backoffSeconds' => [0]], true) . ';');
        file_put_contents($dir . '/database.php', '<?php return ' . var_export(['default' => 'main', 'connections' => ['main' => ['driver' => 'sqlite', 'database' => ':memory:']]], true) . ';');

        try {
            $configuration = new Configuration($dir);
            $manifest = new PackageManager($dir)->loadedManifest();
            $provided = [...EventOutboxDefinitions::definitions($configuration, $manifest), ...RabbitMQDefinitions::definitions($configuration, $manifest)];
        } finally {
            unlink($dir . '/event-outbox.php');
            unlink($dir . '/database.php');
            rmdir($dir);
        }

        $listeners = new ListenerProvider();
        $listeners->addListener(OrderPlaced::class, self::LISTENER, async: true, attempts: 2);

        return new ContainerBuilder()
            ->addDefinitions([
                ...$provided,
                DatabaseConnection::class => $this->database,
                RabbitMQConfig::class => $this->config,
                TracerInterface::class => new SilentTracer(),
                EventSerializerInterface::class => new EventSerializer(null),
                ListenerProvider::class => $listeners,
                self::LISTENER => singleton(fn(): Closure => $this->listener()),
            ])
            ->build();
    }

    private function listener(): Closure
    {
        return function (OrderPlaced $event): void {
            $this->broker->getChannel()->queue_delete($this->config->eventQueue);

            if ($this->failures > 0) {
                $this->failures--;

                throw new RuntimeException('failed on purpose');
            }

            $this->heard[] = $event->order_id;
        };
    }

    /**
     * The publications table, made by the migration the outbox writes into a project.
     */
    private function migrate(): void
    {
        $file = sys_get_temp_dir() . '/phpdot_rabbitmq_outbox_' . uniqid() . '.php';
        file_put_contents($file, OutboxMigration::source(new EventOutboxConfig()));
        $migration = require $file;
        unlink($file);
        self::assertInstanceOf(Migration::class, $migration);
        $migration->up($this->database->schema());
    }

    private static function env(string $name, string $default): string
    {
        $value = getenv($name);

        return is_string($value) && $value !== '' ? $value : $default;
    }
}
