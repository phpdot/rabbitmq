<?php

declare(strict_types=1);

/**
 * A transaction in the tests: work asked for waits for commit(), and rollBack() drops it.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Tests\Support;

use Closure;
use PHPdot\Contracts\Database\AfterCommitInterface;

final class FakeCommits implements AfterCommitInterface
{
    /**
     * @var list<Closure(): void>
     */
    private array $waiting = [];

    public function afterCommit(Closure $work): void
    {
        $this->waiting[] = $work;
    }

    public function commit(): void
    {
        $waiting = $this->waiting;
        $this->waiting = [];

        foreach ($waiting as $work) {
            $work();
        }
    }

    public function rollBack(): void
    {
        $this->waiting = [];
    }
}
