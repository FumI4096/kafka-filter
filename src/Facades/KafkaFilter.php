<?php

namespace Mimon\KafkaFilter\Facades;

use Illuminate\Support\Facades\Facade;
use Mimon\KafkaFilter\Services\KafkaFilterManager;

/**
 * @method static array|null apply(string $topic, array $payload)
 * @method static bool matches(string $topic, array $payload)
 * @method static \Illuminate\Support\Collection getActiveRulesForTopic(string $topic)
 * @method static void clearCache(string $topic)
 *
 * @see \Mimon\KafkaFilter\Services\KafkaFilterManager
 */
class KafkaFilter extends Facade
{
    protected static function getFacadeAccessor(): string
    {
        return KafkaFilterManager::class;
    }
}
