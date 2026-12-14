<?php

declare(strict_types=1);

/**
 * How a background listener run is written on the queue, and read back: JSON with the event's id and type, the
 * listener, and the stored event. Anything else read back is not one.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\RabbitMQ\Event;

use JsonException;
use PHPdot\Contracts\Event\Publication;

final class EventMessage
{
    public static function encode(Publication $publication): string
    {
        return json_encode([
            'event_id' => $publication->eventId,
            'event_type' => $publication->eventType,
            'listener' => $publication->listener,
            'payload' => $publication->payload,
        ], JSON_THROW_ON_ERROR);
    }

    /**
     * The run a message carries, or null when the message is not one.
     */
    public static function decode(string $body): Publication|null
    {
        try {
            $read = json_decode($body, true, 4, JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return null;
        }

        if (!is_array($read)) {
            return null;
        }

        $fields = [];

        foreach (['event_id', 'event_type', 'listener', 'payload'] as $field) {
            if (!is_string($read[$field] ?? null) || $read[$field] === '') {
                return null;
            }

            $fields[$field] = $read[$field];
        }

        return new Publication('', $fields['event_id'], $fields['event_type'], $fields['listener'], $fields['payload']);
    }
}
