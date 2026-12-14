<?php

declare(strict_types=1);

/**
 * Hears OrderPlaced, and fails when told to.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Support;

use Throwable;

final class CountingListener
{
    /**
     * @var list<OrderPlaced>
     */
    public array $heard = [];

    public Throwable|null $fails = null;

    public function __invoke(OrderPlaced $event): void
    {
        if ($this->fails !== null) {
            throw $this->fails;
        }

        $this->heard[] = $event;
    }
}
