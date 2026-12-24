<?php

namespace Mimon\KafkaFilter\Services;

use Illuminate\Support\Facades\DB;
use Mimon\KafkaFilter\Models\KafkaFilterRule;

class KafkaFilterSyncHandler
{
    public const EVENT_RULES_SYNCED = 'KAFKA_FILTER_RULES_SYNCED';

    public function __construct(
        protected KafkaFilterManager $manager,
    ) {}

    public static function normalizeAppCode(?string $appCode): string
    {
        if ($appCode === null) {
            return '';
        }

        return strtoupper(str_replace(['-', ' '], '_', trim($appCode)));
    }

    /**
     * Resolve the Kafka consumer group ID for filter sync.
     * Uses explicit config/env (KAFKA_FILTER_SYNC_GROUP_ID) if set; otherwise defaults to "{APP_CODE}.kafka-filter-sync".
     */
    public function resolveGroupId(?string $appCode = null): string
    {
        $configured = trim((string) config('kafka-filter.sync.group_id', ''));
        if ($configured !== '') {
            return $configured;
        }

        $code = self::normalizeAppCode($appCode ?? (string) config('kafka-filter.sync.app_code', ''));
        if ($code === '') {
            $code = 'APP';
        }

        return "{$code}.kafka-filter-sync";
    }

    /**
     * Handle a decoded JSON snapshot message from the remote filter sync topic.
     * Atomically replaces all remotely synced rules (source = 'remote' / legacy 'cls') while preserving local rules.
     *
     * @param  array<string, mixed>  $payload
     * @return array{applied: bool, synced_count: int, reason: string}
     */
    public function handleMessage(array $payload, ?string $expectedAppCode = null): array
    {
        if (($payload['event'] ?? null) !== self::EVENT_RULES_SYNCED) {
            return [
                'applied' => false,
                'synced_count' => 0,
                'reason' => 'ignored_event',
            ];
        }

        $targetAppCode = self::normalizeAppCode(
            $expectedAppCode ?? (string) config('kafka-filter.sync.app_code', '')
        );

        if ($targetAppCode === '') {
            return [
                'applied' => false,
                'synced_count' => 0,
                'reason' => 'missing_local_app_code',
            ];
        }

        $incomingAppCode = self::normalizeAppCode(
            isset($payload['app_code']) ? (string) $payload['app_code'] : ''
        );

        if ($incomingAppCode === '' || $incomingAppCode !== $targetAppCode) {
            return [
                'applied' => false,
                'synced_count' => 0,
                'reason' => 'app_code_mismatch',
            ];
        }

        $incomingRules = is_array($payload['rules'] ?? null) ? $payload['rules'] : [];
        $affectedTopics = ['*'];
        $syncedCount = 0;

        DB::transaction(function () use ($incomingRules, &$affectedTopics, &$syncedCount): void {
            $remoteSources = KafkaFilterRule::remoteSources();

            $existingTopics = KafkaFilterRule::query()
                ->whereIn('source', $remoteSources)
                ->pluck('topic')
                ->all();

            foreach ($existingTopics as $topic) {
                if (is_string($topic) && trim($topic) !== '') {
                    $affectedTopics[] = trim($topic);
                }
            }

            KafkaFilterRule::query()
                ->whereIn('source', $remoteSources)
                ->delete();

            foreach ($incomingRules as $item) {
                if (! is_array($item)) {
                    continue;
                }

                $topic = trim((string) ($item['topic'] ?? ''));
                if ($topic === '') {
                    continue;
                }

                $affectedTopics[] = $topic;

                KafkaFilterRule::query()->create([
                    'name' => trim((string) ($item['name'] ?? "Synced Rule ({$topic})")),
                    'topic' => $topic,
                    'description' => isset($item['description']) ? (string) $item['description'] : null,
                    'match_mode' => strtolower((string) ($item['match_mode'] ?? 'all')) === 'any' ? 'any' : 'all',
                    'filter_rules' => is_array($item['filter_rules'] ?? null) ? array_values($item['filter_rules']) : [],
                    'allowed_fields' => is_array($item['allowed_fields'] ?? null) ? array_values($item['allowed_fields']) : [],
                    'filter_nested_arrays' => (bool) ($item['filter_nested_arrays'] ?? true),
                    'is_active' => (bool) ($item['is_active'] ?? true),
                    'priority' => (int) ($item['priority'] ?? 0),
                    'source' => KafkaFilterRule::SOURCE_REMOTE,
                    'remote_rule_id' => isset($item['remote_rule_id']) ? (int) $item['remote_rule_id'] : null,
                    'is_overridden' => (bool) ($item['is_overridden'] ?? false),
                ]);

                $syncedCount++;
            }
        });

        foreach (array_values(array_unique($affectedTopics)) as $topic) {
            $this->manager->clearCache($topic);
        }

        return [
            'applied' => true,
            'synced_count' => $syncedCount,
            'reason' => 'synced',
        ];
    }
}
