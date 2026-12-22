<?php

declare(strict_types=1);

/**
 * Adapts `phpdot/rabbitmq`'s `RabbitMQConnection` to `phpdot/pool`'s
 * connector contract.
 *
 * Lets any pool (e.g., `phpdot/pool`) hold and manage `RabbitMQConnection`
 * instances: `connect()` builds a fresh connection and ensures it's open;
 * `isAlive()` reports the underlying AMQP socket state; `reset()` refuses a
 * connection its borrower left state on; `close()` shuts the connection down.
 *
 * The connector itself depends only on `PHPdot\Contracts\Pool\ConnectorInterface`
 * — it does not require `phpdot/pool` at runtime, so `phpdot/rabbitmq` stays
 * usable in non-pooled contexts (FPM, CLI, scripts) without pulling pooling
 * code along.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ;

use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Pool\ConnectorInterface;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use Throwable;

final class RabbitMQConnector implements ConnectorInterface
{
    /**
     * Wire the connector to the tracer and the config every new connection
     * is built from.
     *
     * @param TracerInterface $tracer Observability for each connection this builds
     * @param RabbitMQConfig $config Broker connection settings for each RabbitMQConnection this builds
     */
    public function __construct(
        private readonly TracerInterface $tracer,
        private readonly RabbitMQConfig $config,
    ) {}

    /**
     * Build a fresh `RabbitMQConnection`, opening the AMQP socket before
     * handing it back.
     */
    public function connect(): object
    {
        $connection = new RabbitMQConnection($this->config, $this->tracer);
        $connection->connect();

        return $connection;
    }

    /**
     * Report whether the AMQP socket is still alive and the broker has not hung up on it (a pooled connection only
     * publishes, so it expects nothing while idle). Never throws.
     */
    public function isAlive(object $connection): bool
    {
        if (!$connection instanceof RabbitMQConnection) {
            return false;
        }

        try {
            return $connection->isConnected() && !$connection->hungUp();
        } catch (Throwable) {
            return false;
        }
    }

    /**
     * Refuse a returned connection the last borrower left state on: a channel the
     * broker closed, or a consumer (see `RabbitMQConnection::reusable()`). The pool
     * closes it and the next borrower gets a fresh one. Never throws.
     */
    public function reset(object $connection): bool
    {
        if (!$connection instanceof RabbitMQConnection) {
            return false;
        }

        try {
            return $connection->reusable();
        } catch (Throwable) {
            return false;
        }
    }

    /**
     * Close the connection. Never throws.
     */
    public function close(object $connection): void
    {
        if (!$connection instanceof RabbitMQConnection) {
            return;
        }

        try {
            $connection->close();
        } catch (Throwable) {
        }
    }
}
