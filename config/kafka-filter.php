<?php

return [
    /*
    |--------------------------------------------------------------------------
    | Database Table Name
    |--------------------------------------------------------------------------
    */
    'table_name' => env('KAFKA_FILTER_TABLE', 'kafka_filter_rules'),

    /*
    |--------------------------------------------------------------------------
    | Rule Cache TTL (seconds)
    |--------------------------------------------------------------------------
    */
    'cache_ttl' => (int) env('KAFKA_FILTER_CACHE_TTL', 60),

    /*
    |--------------------------------------------------------------------------
    | Behavior When No Active Rule Matches the Topic
    |--------------------------------------------------------------------------
    | Supported: "allow_all" (pass payload through unchanged) or "deny_all" (drop).
    */
    'unmatched_topic_behavior' => env('KAFKA_FILTER_UNMATCHED_BEHAVIOR', 'allow_all'),

    /*
    |--------------------------------------------------------------------------
    | Event-Driven Sync from UPLB-CLS (CLS.LIVE.kafka-filters)
    |--------------------------------------------------------------------------
    | Automatically falls back to KAFKA_BROKERS and KAFKA_LOGGER_APP_CODE so
    | client apps using mimon/kafka-logger need zero extra .env boilerplate.
    | When group_id is null, defaults to "{APP_CODE}.kafka-filter-sync".
    */
    'sync' => [
        'enabled' => (bool) env('KAFKA_FILTER_SYNC_ENABLED', true),
        'brokers' => env('KAFKA_FILTER_BROKERS', env('KAFKA_BROKERS', '172.16.70.171:9092')),
        'topic' => env('KAFKA_FILTER_SYNC_TOPIC', 'CLS.LIVE.kafka-filters'),
        'app_code' => env('KAFKA_FILTER_APP_CODE', env('KAFKA_LOGGER_APP_CODE', '')),
        'group_id' => env('KAFKA_FILTER_SYNC_GROUP_ID', null),
        'auto_offset_reset' => env('KAFKA_FILTER_SYNC_OFFSET_RESET', 'earliest'),
        'security_protocol' => env('KAFKA_FILTER_SECURITY_PROTOCOL', env('KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT')),
        'sasl_mechanisms' => env('KAFKA_FILTER_SASL_MECHANISMS', env('KAFKA_MECHANISMS', 'PLAINTEXT')),
        'sasl_username' => env('KAFKA_FILTER_SASL_USERNAME', env('KAFKA_USERNAME', null)),
        'sasl_password' => env('KAFKA_FILTER_SASL_PASSWORD', env('KAFKA_PASSWORD', null)),
    ],

    /*
    |--------------------------------------------------------------------------
    | Suggested Field Paths for Quick Selection in Filament UI
    |--------------------------------------------------------------------------
    */
    'suggested_fields' => [
        'uuid',
        'emp_no',
        'full_name',
        'first_name',
        'middle_name',
        'surname',
        'email',
        'is_active',
        'appointments.office_uuid',
        'appointments.office_abbr',
        'appointments.office_name',
        'appointments.position_uuid',
        'appointments.position_name',
        'appointments.category',
        'appointments.type',
        'appointments.is_office_head',
        'appointments.is_active',
    ],
];
