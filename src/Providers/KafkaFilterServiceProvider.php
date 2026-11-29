<?php

namespace Mimon\KafkaFilter\Providers;

use Illuminate\Support\ServiceProvider;
use Mimon\KafkaFilter\Services\KafkaFilterEngine;
use Mimon\KafkaFilter\Services\KafkaFilterManager;

class KafkaFilterServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(
            __DIR__ . '/../../config/kafka-filter.php',
            'kafka-filter'
        );

        $this->app->singleton(KafkaFilterEngine::class);
        $this->app->singleton(KafkaFilterManager::class, function ($app): KafkaFilterManager {
            return new KafkaFilterManager($app->make(KafkaFilterEngine::class));
        });
    }

    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__ . '/../../config/kafka-filter.php' => config_path('kafka-filter.php'),
            ], 'kafka-filter-config');

            $this->publishes([
                __DIR__ . '/../../database/migrations/create_kafka_filter_rules_table.php.stub' => database_path(
                    'migrations/' . date('Y_m_d_His') . '_create_kafka_filter_rules_table.php'
                ),
            ], 'kafka-filter-migrations');
        }
    }
}
