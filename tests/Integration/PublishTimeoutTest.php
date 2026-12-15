<?php

declare(strict_types=1);

/**
 * With the broker down, publishing after a commit waits about publishTimeoutMs once, then logs and drops the runs:
 * a lost event is accepted, a request held for many seconds is not.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Integration;

use PHPdot\Config\Configuration;
use PHPdot\Container\ContainerBuilder;

use function PHPdot\Container\singleton;

use PHPdot\Contracts\Database\AfterCommitInterface;
use PHPdot\Contracts\Event\Publication;
use PHPdot\Contracts\Event\PublicationRecorderInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Pool\PoolRegistry;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Event\AfterCommitPublisher;
use PHPdot\RabbitMQ\RabbitMQDefinitions;
use PHPdot\RabbitMQ\Tests\Support\FakeCommits;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Container\ContainerInterface;

final class PublishTimeoutTest extends TestCase
{
    /**
     * @var resource|null
     */
    private $silent = null;

    protected function tearDown(): void
    {
        if (is_resource($this->silent)) {
            fclose($this->silent);
        }
    }

    #[Test]
    public function aBrokerThatNeverAnswersHoldsTheCommitAboutOneSecondOnce(): void
    {
        $silent = stream_socket_server('tcp://127.0.0.1:0');
        self::assertIsResource($silent, 'a socket that accepts and never answers');
        $this->silent = $silent;
        $port = (int) substr((string) strrchr((string) stream_socket_get_name($silent, false), ':'), 1);

        $elapsed = $this->commitThreeRuns(new RabbitMQConfig(host: '127.0.0.1', port: $port));

        self::assertGreaterThan(0.9, $elapsed, 'it did wait for the broker');
        self::assertLessThan(1.6, $elapsed, 'once, about publishTimeoutMs, not once per run and not timeoutMs with retries');
    }

    #[Test]
    public function aBrokerThatIsStoppedFailsAtOnce(): void
    {
        $probe = stream_socket_server('tcp://127.0.0.1:0');
        self::assertIsResource($probe);
        $port = (int) substr((string) strrchr((string) stream_socket_get_name($probe, false), ':'), 1);
        fclose($probe);

        self::assertLessThan(0.5, $this->commitThreeRuns(new RabbitMQConfig(host: '127.0.0.1', port: $port)));
    }

    /**
     * Two commits in one request, three runs between them, with every send failing.
     */
    private function commitThreeRuns(RabbitMQConfig $config): float
    {
        $commits = new FakeCommits();
        $publisher = $this->container($config, $commits)->get(PublicationRecorderInterface::class);
        self::assertInstanceOf(AfterCommitPublisher::class, $publisher);

        $publisher->record([Publication::pending('e-1', 'App\\Placed', 'App\\A', '{}'), Publication::pending('e-1', 'App\\Placed', 'App\\B', '{}')]);
        $started = microtime(true);
        $commits->commit();
        $publisher->record([Publication::pending('e-2', 'App\\Placed', 'App\\A', '{}')]);
        $commits->commit();

        return microtime(true) - $started;
    }

    private function container(RabbitMQConfig $config, FakeCommits $commits): ContainerInterface
    {
        $dir = sys_get_temp_dir() . '/phpdot_rabbitmq_publish_' . uniqid();
        mkdir($dir);
        $configuration = new Configuration($dir);
        rmdir($dir);

        return new ContainerBuilder()
            ->addDefinitions([
                TracerInterface::class => new SilentTracer(),
                PoolRegistry::class => singleton(static fn(ContainerInterface $c): PoolRegistry => new PoolRegistry($configuration, $c)),
                AfterCommitInterface::class => $commits,
            ])
            ->addDefinitions(RabbitMQDefinitions::publisher($config))
            ->build();
    }
}
