<?php

namespace Mimon\KafkaFilter\Services;

use Illuminate\Support\Collection;
use Illuminate\Support\Facades\Cache;
use Mimon\KafkaFilter\Models\KafkaFilterRule;

class KafkaFilterManager
{
    public function __construct(
        protected KafkaFilterEngine $engine,
    ) {}

    /**
     * Apply active filter rules for a topic to an incoming Kafka payload.
     * Returns the filtered & projected payload, or null if dropped.
     *
     * @param  array<string, mixed>  $payload
     * @return array<string, mixed>|null
     */
    public function apply(string $topic, array $payload): ?array
    {
        $rules = $this->getActiveRulesForTopic($topic);

        if ($rules->isEmpty()) {
            return config('kafka-filter.unmatched_topic_behavior', 'allow_all') === 'deny_all'
                ? null
                : $payload;
        }

        foreach ($rules as $rule) {
            $result = $this->engine->evaluateAndProject(
                payload: $payload,
                conditions: $rule->filter_rules ?? [],
                matchMode: (string) ($rule->match_mode ?: 'all'),
                allowedFields: $rule->allowed_fields ?? [],
                filterNestedArrays: (bool) $rule->filter_nested_arrays,
            );

            if ($result !== null) {
                return $result;
            }
        }

        return null;
    }

    /**
     * Check if a payload matches at least one active rule for the topic.
     *
     * @param  array<string, mixed>  $payload
     */
    public function matches(string $topic, array $payload): bool
    {
        return $this->apply($topic, $payload) !== null;
    }

    /**
     * Get active rules for a topic (ordered by priority ascending, then id).
     *
     * @return Collection<int, KafkaFilterRule>
     */
    public function getActiveRulesForTopic(string $topic): Collection
    {
        $ttl = max(0, (int) config('kafka-filter.cache_ttl', 60));
        $cacheKey = 'kafka_filter:rules:' . md5($topic);

        $resolver = static fn (): Collection => KafkaFilterRule::query()
            ->where('is_active', true)
            ->where(function ($query) use ($topic): void {
                $query->where('topic', $topic)->orWhere('topic', '*');
            })
            ->orderBy('priority')
            ->orderBy('id')
            ->get();

        if ($ttl === 0) {
            return $resolver();
        }

        try {
            return Cache::remember($cacheKey, $ttl, $resolver);
        } catch (\Throwable) {
            return $resolver();
        }
    }

    public function clearCache(string $topic): void
    {
        try {
            Cache::forget('kafka_filter:rules:' . md5($topic));
        } catch (\Throwable) {
            // Ignore cache errors if cache driver is unavailable.
        }
    }
}
