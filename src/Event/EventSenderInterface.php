<?php

declare(strict_types=1);

/**
 * Sends one background listener run (a publication, the whole event with it) to the workers.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use PHPdot\Contracts\Event\Publication;

interface EventSenderInterface
{
    public function send(Publication $publication): void;
}
