<?php

declare(strict_types=1);

/**
 * Takes an event's background listener runs from the dispatcher and sends them to the broker once the caller's
 * transaction has committed: held until then, dropped if it rolls back, sent at once when none is open. Nothing is
 * written to the database. A send that fails after the commit is logged and the run is lost: the change is kept and
 * is never undone for it.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use PHPdot\Contracts\Database\AfterCommitInterface;
use PHPdot\Contracts\Event\Publication;
use PHPdot\Contracts\Event\PublicationRecorderInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\RabbitMQ\Exception\PublishException;
use Throwable;

final readonly class AfterCommitPublisher implements PublicationRecorderInterface
{
    /**
     * @param EventSenderInterface $sender Sends one run to the workers
     * @param TracerInterface $tracer Logs a send that failed after the commit
     * @param AfterCommitInterface|null $commits The caller's database connection; without one, runs are sent at once
     */
    public function __construct(
        private EventSenderInterface $sender,
        private TracerInterface $tracer,
        private AfterCommitInterface|null $commits = null,
    ) {}

    /**
     * @throws PublishException When a listener asks to be delayed: the broker path runs a listener as soon as it can
     */
    public function record(array $publications): void
    {
        foreach ($publications as $publication) {
            if ($publication->delay > 0) {
                throw PublishException::cannotDelay($publication->listener);
            }
        }

        $send = function () use ($publications): void {
            foreach ($publications as $publication) {
                $this->send($publication);
            }
        };

        if ($this->commits === null) {
            $send();

            return;
        }

        $this->commits->afterCommit($send);
    }

    private function send(Publication $publication): void
    {
        try {
            $this->sender->send($publication);
        } catch (Throwable $failure) {
            $this->tracer->channel('queue')->error('event.publish_failed', [
                'event' => $publication->eventType,
                'event_id' => $publication->eventId,
                'listener' => $publication->listener,
                'exception' => $failure::class,
                'message' => $failure->getMessage(),
            ]);
        }
    }
}
