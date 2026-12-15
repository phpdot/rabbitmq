<?php

declare(strict_types=1);

/**
 * Takes an event's background listener runs from the dispatcher and sends them to the broker once the caller's
 * transaction has committed: held until then, dropped if it rolls back, sent at once when none is open. Nothing is
 * written to the database. A send that fails after the commit is logged and the run is lost: the change is kept and
 * is never undone for it. After one failure the broker is taken as down for DOWN_SECONDS: every run in that time is
 * logged and dropped without trying, so a request waits for the broker once at most (one publishTimeoutMs), and a
 * long-running command tries again once the moment has passed.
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

final class AfterCommitPublisher implements PublicationRecorderInterface
{
    /**
     * How long a failed send makes the broker count as down: longer than a request lasts.
     */
    public const int DOWN_SECONDS = 5;

    /**
     * The failure that showed the broker down; null while sends get through.
     */
    private Throwable|null $down = null;

    /**
     * When the broker counts as up again.
     */
    private float $downUntil = 0.0;

    /**
     * @param EventSenderInterface $sender Sends one run to the workers
     * @param TracerInterface $tracer Logs a send that failed after the commit
     * @param AfterCommitInterface|null $commits The caller's database connection; without one, runs are sent at once
     */
    public function __construct(
        private readonly EventSenderInterface $sender,
        private readonly TracerInterface $tracer,
        private readonly AfterCommitInterface|null $commits = null,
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
        if ($this->down === null || microtime(true) >= $this->downUntil) {
            try {
                $this->sender->send($publication);
                $this->down = null;

                return;
            } catch (Throwable $failure) {
                $this->down = $failure;
                $this->downUntil = microtime(true) + self::DOWN_SECONDS;
            }
        }

        $this->tracer->channel('queue')->error('event.publish_failed', [
            'outcome' => 'dropped',
            'event' => $publication->eventType,
            'event_id' => $publication->eventId,
            'listener' => $publication->listener,
            'exception' => $this->down::class,
            'message' => $this->down->getMessage(),
        ]);
    }
}
