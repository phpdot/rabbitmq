<?php

declare(strict_types=1);

/**
 * The worker runs only a registered async listener of the event a message carries, as its actor; anything else, and
 * any failure, is dead-lettered.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Event;

use PHPdot\Contracts\Event\Envelope;
use PHPdot\Contracts\Event\Publication;
use PHPdot\Contracts\Security\ActorRunnerInterface;
use PHPdot\Event\EventSerializer;
use PHPdot\Event\ListenerProvider;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Event\EventConsumer;
use PHPdot\RabbitMQ\Event\EventMessage;
use PHPdot\RabbitMQ\Tests\Support\CountingListener;
use PHPdot\RabbitMQ\Tests\Support\OrderPlaced;
use PHPdot\RabbitMQ\Tests\Support\RecordingActors;
use PHPdot\RabbitMQ\Tests\Support\Services;
use PHPdot\RabbitMQ\Tests\Support\SilentTracer;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;

final class EventConsumerTest extends TestCase
{
    private CountingListener $listener;

    private RecordingActors $actors;

    private EventSerializer $serializer;

    protected function setUp(): void
    {
        $this->listener = new CountingListener();
        $this->actors = new RecordingActors();
        $this->serializer = new EventSerializer(null);
    }

    #[Test]
    public function aRegisteredAsyncListenerRunsAsWhoeverCausedTheEvent(): void
    {
        $event = new OrderPlaced($this->envelope(), 'o-1');

        self::assertSame(TaskStatus::SUCCESS, $this->consumer()->handle($this->message($event, CountingListener::class)));
        self::assertEquals([$event], $this->listener->heard);
        self::assertSame(['user-7'], $this->actors->ranAs);
    }

    #[Test]
    public function aListenerThatFailsGoesToTheDeadLetterQueue(): void
    {
        $this->listener->fails = new RuntimeException('the mail server is down');

        self::assertSame(TaskStatus::DEAD, $this->consumer()->handle($this->message(new OrderPlaced($this->envelope(), 'o-1'), CountingListener::class)));
    }

    #[Test]
    public function aMessageCannotSummonAClassThatIsNotARegisteredAsyncListener(): void
    {
        $event = new OrderPlaced($this->envelope(), 'o-1');

        self::assertSame(TaskStatus::DEAD, $this->consumer()->handle($this->message($event, stdClass::class)), 'a sync listener');
        self::assertSame(TaskStatus::DEAD, $this->consumer()->handle($this->message($event, RuntimeException::class)), 'not a listener at all');
        self::assertSame(TaskStatus::DEAD, $this->consumer()->handle(EventMessage::encode(Publication::pending('e', stdClass::class, CountingListener::class, '{}'))), 'not a background event');
        self::assertSame(TaskStatus::DEAD, $this->consumer()->handle('{"garbage":true}'));
        self::assertSame([], $this->listener->heard);
    }

    #[Test]
    public function theWorkerIsToldTheFailureItselfSoTheDeadMessageCarriesItsWords(): void
    {
        $this->listener->fails = new RuntimeException('the mail server is down');

        $this->expectExceptionObject($this->listener->fails);

        $this->consumer()->run($this->message(new OrderPlaced($this->envelope(), 'o-1'), CountingListener::class));
    }

    private function consumer(): EventConsumer
    {
        $listeners = new ListenerProvider();
        $listeners->addListener(OrderPlaced::class, CountingListener::class, async: true);
        $listeners->addListener(OrderPlaced::class, stdClass::class);

        return new EventConsumer($this->serializer, $listeners, new Services([
            CountingListener::class => $this->listener,
            stdClass::class => new stdClass(),
            ActorRunnerInterface::class => $this->actors,
        ]), new SilentTracer());
    }

    private function message(OrderPlaced $event, string $listener): string
    {
        return EventMessage::encode(Publication::pending($event->envelope->event_id, $event::class, $listener, $this->serializer->serialize($event)));
    }

    private function envelope(): Envelope
    {
        return new Envelope('event-1', '2026-12-15T10:00:00Z', null, 'user-7', '');
    }
}
