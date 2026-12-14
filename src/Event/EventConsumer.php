<?php

declare(strict_types=1);

/**
 * Runs the background listener a message names, for the event it carries: as whoever caused the event and under its
 * trace, when the container binds the two contracts that do it. Only a listener registered as async for that event
 * is ever run, so a message cannot summon any other class. A listener that throws, or a message that is not a run,
 * is dead-lettered at once, to be seen and replayed; nothing is retried on its own.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use PHPdot\Contracts\Event\AsyncEventInterface;
use PHPdot\Contracts\Event\EventSerializerInterface;
use PHPdot\Contracts\Event\Publication;
use PHPdot\Contracts\Logs\TraceKernelInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Security\ActorRunnerInterface;
use PHPdot\Event\ListenerProvider;
use PHPdot\RabbitMQ\Enum\TaskStatus;
use PHPdot\RabbitMQ\Exception\ConsumeException;
use Psr\Container\ContainerInterface;
use Throwable;

final readonly class EventConsumer
{
    public function __construct(
        private EventSerializerInterface $serializer,
        private ListenerProvider $listeners,
        private ContainerInterface $container,
        private TracerInterface $tracer,
    ) {}

    /**
     * Runs the message's listener; any failure is logged and answered DEAD, to be dead-lettered.
     */
    public function handle(string $body): TaskStatus
    {
        try {
            $this->run($body);
        } catch (Throwable) {
            return TaskStatus::DEAD;
        }

        return TaskStatus::SUCCESS;
    }

    /**
     * Runs the message's listener. A failure is logged and thrown, so the consumer dead-letters the message with
     * the failure's own words as its reason.
     *
     * @throws Throwable When the message is not a run this application may run, or its listener throws
     */
    public function run(string $body): void
    {
        $run = EventMessage::decode($body);

        if ($run === null) {
            throw $this->dead(null, ConsumeException::refusedRun('the message is not one'));
        }

        try {
            $event = $this->open($run);
        } catch (Throwable $refused) {
            throw $this->dead($run, $refused);
        }

        $traces = $this->container->has(TraceKernelInterface::class) ? $this->container->get(TraceKernelInterface::class) : null;
        $work = fn(): null => $this->listen($run, $event, $traces instanceof TraceKernelInterface);

        if ($traces instanceof TraceKernelInterface) {
            $traces->handle($run->listener, $work, $event->envelope->traceparent === '' ? null : $event->envelope->traceparent);
        } else {
            $work();
        }
    }

    /**
     * @throws Throwable The listener's failure
     */
    private function listen(Publication $run, AsyncEventInterface $event, bool $traced): null
    {
        $work = function () use ($run, $event): void {
            $listener = $this->container->get($run->listener);

            if (!is_callable($listener)) {
                throw ConsumeException::refusedRun("{$run->listener} cannot be called");
            }

            $listener($event);
        };

        try {
            $actors = $this->container->has(ActorRunnerInterface::class) ? $this->container->get(ActorRunnerInterface::class) : null;

            if ($actors instanceof ActorRunnerInterface && $event->envelope->actor_id !== null) {
                $actors->runAs($event->envelope->actor_id, $work);
            } else {
                $work();
            }
        } catch (Throwable $failure) {
            if ($traced) {
                $this->tracer->current()->setStatus('error', $failure->getMessage());
            }

            throw $this->dead($run, $failure);
        }

        return null;
    }

    /**
     * The event the run carries, once its listener is known to be an async listener of it.
     *
     * @throws ConsumeException
     */
    private function open(Publication $run): AsyncEventInterface
    {
        if (!class_exists($run->eventType) || !is_subclass_of($run->eventType, AsyncEventInterface::class)) {
            throw ConsumeException::refusedRun("{$run->eventType} is not a background event");
        }

        $event = $this->serializer->deserialize($run->eventType, $run->payload);

        if (!$event instanceof $run->eventType) {
            throw ConsumeException::refusedRun("{$run->eventType} rebuilt as another class");
        }

        foreach ($this->listeners->entriesForEvent($event) as $entry) {
            if ($entry->handlerClass === $run->listener && $entry->async && $entry->enabled) {
                return $event;
            }
        }

        throw ConsumeException::refusedRun("{$run->listener} is not an async listener of {$run->eventType}");
    }

    /**
     * Logs why the run is dead-lettered, and hands the failure back to be thrown.
     */
    private function dead(Publication|null $run, Throwable $reason): Throwable
    {
        $this->tracer->channel('queue')->error('event.listener_failed', [
            'event' => $run?->eventType,
            'event_id' => $run?->eventId,
            'listener' => $run?->listener,
            'exception' => $reason::class,
            'message' => $reason->getMessage(),
        ]);

        return $reason;
    }
}
