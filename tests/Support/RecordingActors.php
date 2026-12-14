<?php

declare(strict_types=1);

/**
 * Runs work as an actor and remembers who.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Support;

use PHPdot\Contracts\Security\ActorRunnerInterface;

final class RecordingActors implements ActorRunnerInterface
{
    /**
     * @var list<string>
     */
    public array $ranAs = [];

    public function runAs(string $actor, callable $work): mixed
    {
        $this->ranAs[] = $actor;

        return $work();
    }
}
