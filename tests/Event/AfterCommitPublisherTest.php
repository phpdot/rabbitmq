<?php

declare(strict_types=1);

/**
 * An event's listener runs are sent to the broker only once the caller's transaction commits.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Event;

use PHPdot\Contracts\Event\Publication;
use PHPdot\RabbitMQ\Event\AfterCommitPublisher;
use PHPdot\RabbitMQ\Event\EventMessage;
use PHPdot\RabbitMQ\Exception\PublishException;
use PHPdot\RabbitMQ\Tests\Support\FakeCommits;
use PHPdot\RabbitMQ\Tests\Support\RecordingSender;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

final class AfterCommitPublisherTest extends TestCase
{
    private RecordingSender $sender;

    private FakeCommits $commits;

    protected function setUp(): void
    {
        $this->sender = new RecordingSender();
        $this->commits = new FakeCommits();
    }

    #[Test]
    public function nothingIsSentUntilTheTransactionCommits(): void
    {
        $this->publisher()->record([$this->listenerRun('A'), $this->listenerRun('B')]);

        self::assertSame([], $this->sender->sent, 'never inside the transaction');

        $this->commits->commit();

        self::assertSame(['A', 'B'], $this->sender->listeners());
    }

    #[Test]
    public function nothingIsSentWhenTheTransactionRollsBack(): void
    {
        $this->publisher()->record([$this->listenerRun('A')]);
        $this->commits->rollBack();
        $this->commits->commit();

        self::assertSame([], $this->sender->sent);
    }

    #[Test]
    public function withNoDatabaseItIsSentAtOnce(): void
    {
        new AfterCommitPublisher($this->sender, new SilentTracer())->record([$this->listenerRun('A')]);

        self::assertCount(1, $this->sender->sent);
    }

    #[Test]
    public function aBrokerThatIsDownAfterTheCommitLosesTheRunAndKeepsTheCommit(): void
    {
        $this->sender->down = true;
        $publisher = $this->publisher();
        $publisher->record([$this->listenerRun('A'), $this->listenerRun('B')]);
        $this->commits->commit();
        $publisher->record([$this->listenerRun('C')]);
        $this->commits->commit();

        self::assertSame([], $this->sender->sent);
        self::assertSame(1, $this->sender->tries, 'once down, the rest of the request is dropped without waiting again');
    }

    #[Test]
    public function aDelayedListenerIsRefusedBeforeAnythingIsHeld(): void
    {
        $this->expectException(PublishException::class);

        $this->publisher()->record([Publication::pending('event-1', 'App\\Placed', 'A', '{}', delay: 60)]);
    }

    #[Test]
    public function theMessageCarriesTheWholeRunAndReadsBack(): void
    {
        $run = Publication::pending('event-1', 'App\\Placed', 'App\\Listener', '{"order_id":"o-1"}', 5);
        $read = EventMessage::decode(EventMessage::encode($run));

        self::assertSame(['event-1', 'App\\Placed', 'App\\Listener', '{"order_id":"o-1"}'], [$read?->eventId, $read?->eventType, $read?->listener, $read?->payload]);
        self::assertNull(EventMessage::decode('not json'));
        self::assertNull(EventMessage::decode('{"event_id":"e","event_type":"T","listener":""}'));
    }

    private function publisher(): AfterCommitPublisher
    {
        return new AfterCommitPublisher($this->sender, new SilentTracer(), $this->commits);
    }

    private function listenerRun(string $listener): Publication
    {
        return Publication::pending('event-1', 'App\\Placed', $listener, '{}');
    }
}
