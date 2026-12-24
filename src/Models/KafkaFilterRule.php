<?php

namespace Mimon\KafkaFilter\Models;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Support\Facades\Cache;

class KafkaFilterRule extends Model
{
    public const SOURCE_LOCAL = 'local';

    public const SOURCE_CLS = 'cls';

    protected $fillable = [
        'name',
        'topic',
        'description',
        'match_mode',
        'filter_rules',
        'allowed_fields',
        'filter_nested_arrays',
        'is_active',
        'priority',
        'source',
        'remote_rule_id',
        'is_overridden',
    ];

    protected function casts(): array
    {
        return [
            'filter_rules' => 'array',
            'allowed_fields' => 'array',
            'filter_nested_arrays' => 'boolean',
            'is_active' => 'boolean',
            'priority' => 'integer',
            'remote_rule_id' => 'integer',
            'is_overridden' => 'boolean',
        ];
    }

    public function isSyncedFromCls(): bool
    {
        return strtolower((string) ($this->source ?? self::SOURCE_LOCAL)) === self::SOURCE_CLS;
    }

    public function getTable(): string
    {
        return (string) config('kafka-filter.table_name', 'kafka_filter_rules');
    }

    protected static function booted(): void
    {
        $clearCache = static function (self $rule): void {
            try {
                Cache::forget('kafka_filter:rules:' . md5((string) $rule->topic));
            } catch (\Throwable) {
                // Ignore cache errors if cache driver is unavailable.
            }
        };

        static::saved($clearCache);
        static::deleted($clearCache);
    }
}
