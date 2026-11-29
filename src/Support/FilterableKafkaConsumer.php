<?php

namespace Mimon\KafkaFilter\Support;

use Closure;
use Mimon\KafkaFilter\Facades\KafkaFilter;

/**
 * Lightweight wrapper for mateusjunges/laravel-kafka (or any message consumer)
 * that filters & projects incoming payloads before invoking the app handler.
 */
class FilterableKafkaConsumer
{
    /**
     * Wrap a consumer callback so non-matching messages are skipped and
     * matching messages receive only the allowed fields.
     *
     * @param  Closure(array<string, mixed>, mixed): void  $handler
     */
    public static function wrap(Closure $handler): Closure
    {
        return static function (mixed $message) use ($handler): void {
            $topic = method_exists($message, 'getTopicName')
                ? (string) $message->getTopicName()
                : (string) ($message->topic_name ?? '');

            $body = method_exists($message, 'getBody')
                ? $message->getBody()
                : ($message->body ?? []);

            if (is_string($body)) {
                $decoded = json_decode($body, true);
                $body = is_array($decoded) ? $decoded : [];
            }

            if (! is_array($body)) {
                return;
            }

            $filtered = KafkaFilter::apply($topic, $body);
            if ($filtered === null) {
                return;
            }

            $handler($filtered, $message);
        };
    }
}
