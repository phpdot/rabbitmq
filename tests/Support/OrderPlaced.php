<?php

declare(strict_types=1);

/**
 * A background event for the tests: an order and who placed it.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Support;

use PHPdot\Contracts\Event\AsyncEventInterface;
use PHPdot\Contracts\Event\Envelope;

final readonly class OrderPlaced implements AsyncEventInterface
{
    public function __construct(
        public Envelope $envelope,
        public string $order_id,
    ) {}
}
