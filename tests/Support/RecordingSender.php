<?php

declare(strict_types=1);

/**
 * Keeps what would be sent to the broker, and fails when told to.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Support;

use PHPdot\Contracts\Event\Publication;
use PHPdot\RabbitMQ\Event\EventSenderInterface;
use RuntimeException;

final class RecordingSender implements EventSenderInterface
{
    /**
     * @var list<Publication>
     */
    public array $sent = [];

    public bool $down = false;

    public int $tries = 0;

    public function send(Publication $publication): void
    {
        $this->tries++;

        if ($this->down) {
            throw new RuntimeException('The broker is down.');
        }

        $this->sent[] = $publication;
    }

    /**
     * The listeners of what was sent, in order.
     *
     * @return list<string>
     */
    public function listeners(): array
    {
        return array_map(static fn(Publication $publication): string => $publication->listener, $this->sent);
    }
}
