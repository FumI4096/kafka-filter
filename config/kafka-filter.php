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
