# phpdot/rabbitmq

A RabbitMQ client for PHP built on [php-amqplib](https://github.com/php-amqplib/php-amqplib): declarative
topology (exchanges, queues, bindings), fluent publish and consume, built-in retry with dead-lettering,
message replay, a set of Symfony Console commands for operating queues, and a connector so
[phpdot/pool](https://github.com/phpdot/pool) can hold and recycle connections.

## Table of Contents

- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Architecture](#architecture)
- [Testing](#testing)
- [License](#license)

## Requirements

| Requirement | Constraint |
|---|---|
| PHP | `>= 8.5` |
| `phpdot/console` | `^0.7` |
| `php-amqplib/php-amqplib` | `^3.0` |
| `phpdot/contracts` | `^0.7` |
| `phpdot/event` | `^0.7` |
| `phpdot/pool` | `^0.7`, when publishing after commit (event-outbox not installed) |
| `symfony/console` | `^8.0` |

php-amqplib brings `ext-sockets` and `ext-mbstring`. `phpdot/container` is a dev-only suggestion — the
`#[Config('rabbitmq')]` attribute on `RabbitMQConfig` is inert until a phpdot application reflects it.

## Installation

```bash
composer require phpdot/rabbitmq
```

## Usage

### Publish and consume

Topology is declared once in the config; the connection ensures it before publishing or consuming:

```php
use PHPdot\RabbitMQ\RabbitMQConnection;
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Message;
use PHPdot\RabbitMQ\Enum\TaskStatus;

$conn = new RabbitMQConnection(new RabbitMQConfig(
    host: 'localhost',
    exchanges: ['tasks' => ['type' => 'direct', 'durable' => true]],
    queues: [
        'tasks.process' => [
            'bindings' => [['exchange' => 'tasks', 'routing_key' => 'task.new']],
            'durable' => true,
        ],
    ],
));

$conn->message('{"task":"send_email"}')->publish('tasks', 'task.new');

$conn->consume('tasks.process')->execute(function (Message $msg): TaskStatus {
    processTask(json_decode($msg->body(), true));

    return TaskStatus::SUCCESS;
});
```

Returning `TaskStatus::SUCCESS` acks the message, `RETRY` requeues it through the retry flow, and
`DEAD` dead-letters it.

### Retry and dead-lettering

A queue can declare a retry flow (delayed re-delivery) and a dead-letter target. Messages that exhaust
their retries land on the dead-letter queue, where they can be inspected and replayed:

```php
$result = $conn->replay('tasks.process.dead')
    ->limit(10)
    ->execute();
```

### Background events, straight to the broker

Without `phpdot/event-outbox` installed, the package's provider binds `Event\AfterCommitPublisher` as
`phpdot/event`'s `PublicationRecorderInterface`. An event's async listener runs are **held until the caller's
transaction commits** (through `AfterCommitInterface`, the database connection's), then published; a rollback
drops them; with no transaction open they are published at once. Nothing is written to the database.

Each message carries the whole run: `{event_id, event_type, listener, payload}` (`Event\EventMessage`), with the
listener's priority. `events:consume` runs them (`Event\EventConsumer`): only a listener registered as async for
that event is ever run, as the event's actor and under its trace when those contracts are bound.

| What fails | What happens |
|---|---|
| the listener throws, or the message is not a run it may run | the message goes to the dead-letter queue (`eventDeadQueue`) at once, the failure's words as `x-failed-reason` and its priority kept; see it with `rabbitmq:peek`, run it again with `rabbitmq:replay` (every operator command reads the event queues too) |
| the broker refuses the publish after the commit | logged (`event.publish_failed`) and the run is lost: the commit is kept |
| a listener asks for `delay` | refused at dispatch: delays are the outbox's |

This path is for work whose loss is acceptable (a notification, a mail, a live update). Work that must never be lost
installs `phpdot/event-outbox`, whose store then records the runs in the caller's transaction instead.

| `config/rabbitmq.php` | Default | |
|---|---|---|
| `eventExchange` | `events` | the exchange the runs (or, with the outbox, the ids) are published to |
| `eventQueue` | `events.work` | the queue the workers consume |
| `eventDeadQueue` | `events.dead` | where a failed run waits |
| `publishTimeoutMs` | `1000` | the longest publishing after a commit waits for the broker |
| `publishPool` | `[]` | the publisher's pool sizing, the keys of `config/pool.php` (`minConnections` 0 and `borrowTimeout` of one publish unless set) |

### Carrying event publications (with the outbox)

`Event\RabbitMqPublicationTransport` implements `PublicationTransportInterface` for
`phpdot/event-outbox`: it moves a publication's id from the relay to the workers. In a phpdot
application the package's provider (`RabbitMQDefinitions`) binds it, so `events:relay` and `events:work` run once the
connection in `config/rabbitmq.php` is set. Nothing else is declared: the exchange and the queue,
durable and with priorities, are made on first use, over a connection the transport keeps to itself.

**Applications that share a virtual host each need their own names**, or one application's worker
takes, and loses, the other's ids. An exchange or queue of that name you define under `exchanges` or
`queues` is used as you wrote it; its binding key is `RabbitMQConfig::EVENT_KEY`.

Without a container, the same by hand:

```php
use PHPdot\RabbitMQ\Config\RabbitMQConfig;
use PHPdot\RabbitMQ\Event\RabbitMqPublicationTransport;
use PHPdot\RabbitMQ\RabbitMQConnection;

$connection = new RabbitMQConnection($config->withEvents(), $tracer);

new RabbitMqPublicationTransport($connection, $tracer, $config->eventExchange, $config->eventQueue, RabbitMQConfig::EVENT_KEY);
```

The message body is the id and nothing else, published with the listener's priority. A delivered id is **always
acknowledged** once the handler returns, even when it throws: success, retry and failure are
recorded in the publication store, so this path uses no retry queue and no dead letter.

### Reading database changes

`Cdc\RabbitMqChangeSource` implements `ChangeSourceInterface` for `phpdot/cdc`: it hands the
drain one change message at a time, in the order the queue holds them.

```php
use PHPdot\RabbitMQ\Cdc\RabbitMqChangeSource;

new RabbitMqChangeSource($connection, $tracer, $config); // reads the queue from changeQueue
```

Under phpdot/package it is the bound `ChangeSourceInterface`; the queue it reads is `changeQueue`
in `config/rabbitmq.php`.

Every delivery is acknowledged once the drain has taken it — a change is never retried. A lost
connection is logged, waited out and the queue consumed again; the source returns only when the
broker ends the consume.

### CLI commands

The package ships Symfony Console commands for operating queues — `rabbitmq:status`, `rabbitmq:queues`,
`rabbitmq:topology:declare`, `rabbitmq:peek`, `rabbitmq:replay`, and `rabbitmq:dlq:analyze` — and
`events:consume`, the worker of background events sent straight to the broker. Register them in your console
application.

### Pooling

Consumers are NOT pooled: AMQP wants one long-lived connection per process with its channels inside, and a
consumer's prefetch and tags belong to its connection. `RabbitMQConnection` is `#[Scoped]`: each long-running
command (the worker, the relay, the CDC drain) holds its own.

The publisher after commit is pooled, as database and Redis connections are: it runs inside requests. Its
connection is the container entry `rabbitmq.publish`, `pooled()` through `RabbitMQConnector`; a request borrows it
when it sends its first run and hands it back when its scope ends. phpdot/pool is then required: without it the
boot stops. A pooled connection the broker hung up on (it restarted) is seen before a run is written to it (its
socket has something to read while it expects nothing) and dialled again, by the sender and by the pool's liveness
check, so a restart of the broker loses no run.

The pool runs `RabbitMQConnector::reset()` on every connection it takes back. A borrower that reached the channel
can leave state on it: a channel it closed, a consumer, or a channel the broker closed after an error once that
close has reached the socket, is seen there and the connection refused, so the next borrower gets a fresh one (a
close still on its way is caught by the sender's own check before its next publish). Confirm mode, transaction mode, QoS and the return, ack and nack
listeners cannot be undone on an open channel nor seen from outside php-amqplib; the package never sets them on the
pooled connection, which only declares exchanges and publishes.

With the broker down, a request waits for it once, at most `publishTimeoutMs` (one dial or one write, never
retried), then logs `event.publish_failed` and drops the run; for the next five seconds every run is dropped without
trying. The pool opens nothing ahead (`minConnections` 0) and a borrow waits no longer than a publish, unless
`publishPool` says otherwise.

## Architecture

`RabbitMQConnection` owns a php-amqplib stream connection and channel, and drives topology declaration,
resilient reconnection, and lifecycle. `Publisher`, `Consumer`, `TopologyManager`, and `Replayer` build
on it; `RabbitMQConnector` bridges to `phpdot/pool`.

```mermaid
graph TD
    APP["Application / phpdot/pool"]
    CONNECTOR["RabbitMQConnector<br/><br/>Contracts Pool ConnectorInterface:<br/>connect / isAlive / reset / close"]
    CONN["RabbitMQConnection<br/><br/>topology, resilient reconnect,<br/>channel lifecycle"]
    OPS["Publisher / Consumer<br/>TopologyManager / Replayer<br/><br/>publish, consume, retry + DLQ, replay"]
    CLI["Cli\\Command\\*<br/><br/>Symfony Console: status, queues,<br/>peek, replay, dlq:analyze, events:consume"]
    AMQP["php-amqplib<br/><br/>AMQPStreamConnection + channel"]

    APP --> CONNECTOR
    CONNECTOR --> CONN
    APP --> OPS
    CLI --> OPS
    OPS --> CONN
    CONN --> AMQP
```

## Testing

```bash
composer install
composer test        # PHPUnit
composer analyse     # PHPStan, level max + strict rules
composer cs-check    # PHP-CS-Fixer
composer check       # All three
```

The unit suite runs with no broker. The integration suite connects to a RabbitMQ at `localhost:5672`
and **skips automatically when none is reachable**.

## License

MIT.

**This repository is a read-only mirror**, generated by CI from
[phpdot/monorepo](https://github.com/phpdot/monorepo). [Pull requests](https://github.com/phpdot/monorepo/pulls)
and [issues](https://github.com/phpdot/monorepo/issues) belong in the monorepo.
