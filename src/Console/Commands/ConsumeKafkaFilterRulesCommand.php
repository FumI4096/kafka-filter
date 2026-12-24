<?php

namespace Mimon\KafkaFilter\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;
use Mimon\KafkaFilter\Services\KafkaFilterSyncHandler;

class ConsumeKafkaFilterRulesCommand extends Command
{
    protected $signature = 'kafka-filter:consume
        {--topic= : Override the CLS Kafka filter sync topic}
        {--group-id= : Override the Kafka consumer group ID}
        {--app-code= : Override the target application code}
        {--once : Process a single poll cycle and exit}';

    protected $description = 'Consume CLS.LIVE.kafka-filters snapshots from UPLB-CLS and sync local kafka_filter_rules';

    protected bool $shouldRun = true;

    public function handle(KafkaFilterSyncHandler $handler): int
    {
        if (! config('kafka-filter.sync.enabled', true)) {
            $this->warn('Kafka filter sync is disabled (KAFKA_FILTER_SYNC_ENABLED=false).');

            return self::SUCCESS;
        }

        if (! extension_loaded('rdkafka') || ! class_exists(\RdKafka\KafkaConsumer::class)) {
            $this->error('The PHP rdkafka extension is required to run kafka-filter:consume.');

            return self::FAILURE;
        }

        $brokers = trim((string) config('kafka-filter.sync.brokers', ''));
        if ($brokers === '') {
            $this->error('No Kafka brokers configured (set KAFKA_FILTER_BROKERS or KAFKA_BROKERS).');

            return self::FAILURE;
        }

        $appCode = KafkaFilterSyncHandler::normalizeAppCode(
            (string) ($this->option('app-code') ?: config('kafka-filter.sync.app_code', ''))
        );
        if ($appCode === '') {
            $this->error('No application code configured (set KAFKA_FILTER_APP_CODE or KAFKA_LOGGER_APP_CODE).');

            return self::FAILURE;
        }

        $topic = trim((string) ($this->option('topic') ?: config('kafka-filter.sync.topic', 'CLS.LIVE.kafka-filters')));
        $groupId = trim((string) ($this->option('group-id') ?: $handler->resolveGroupId($appCode)));
        $offsetReset = trim((string) config('kafka-filter.sync.auto_offset_reset', 'earliest')) ?: 'earliest';

        $this->registerSignalHandlers();

        $conf = new \RdKafka\Conf();
        $conf->set('metadata.broker.list', $brokers);
        $conf->set('group.id', $groupId);
        $conf->set('auto.offset.reset', $offsetReset);
        $conf->set('enable.auto.commit', 'false');

        $securityProtocol = strtoupper(trim((string) config('kafka-filter.sync.security_protocol', 'PLAINTEXT')));
        if ($securityProtocol !== '' && $securityProtocol !== 'PLAINTEXT') {
            $conf->set('security.protocol', $securityProtocol);
            $mechanism = (string) config('kafka-filter.sync.sasl_mechanisms', '');
            $username = (string) config('kafka-filter.sync.sasl_username', '');
            $password = (string) config('kafka-filter.sync.sasl_password', '');

            if ($mechanism !== '' && $mechanism !== 'PLAINTEXT') {
                $conf->set('sasl.mechanisms', $mechanism);
            }
            if ($username !== '') {
                $conf->set('sasl.username', $username);
                $conf->set('sasl.password', $password);
            }
        }

        $consumer = new \RdKafka\KafkaConsumer($conf);
        $consumer->subscribe([$topic]);

        $this->info("Listening for CLS filter snapshots on [{$topic}] (app_code={$appCode}, group={$groupId}, brokers={$brokers})...");

        $runOnce = (bool) $this->option('once');

        try {
            while ($this->shouldRun) {
                if (function_exists('pcntl_signal_dispatch')) {
                    pcntl_signal_dispatch();
                }

                $message = $consumer->consume(2000);

                if ($message === null) {
                    if ($runOnce) {
                        break;
                    }
                    continue;
                }

                switch ($message->err) {
                    case RD_KAFKA_RESP_ERR_NO_ERROR:
                        $decoded = json_decode((string) $message->payload, true);
                        if (is_array($decoded)) {
                            $result = $handler->handleMessage($decoded, $appCode);
                            if ($result['applied']) {
                                $this->info("Synced {$result['synced_count']} CLS filter rule(s) for {$appCode} (offset {$message->offset}).");
                            }
                        } else {
                            Log::warning('kafka-filter:consume received non-JSON payload.', [
                                'topic' => $topic,
                                'offset' => $message->offset,
                            ]);
                        }

                        $consumer->commit($message);
                        break;

                    case RD_KAFKA_RESP_ERR__PARTITION_EOF:
                    case RD_KAFKA_RESP_ERR__TIMED_OUT:
                        break;

                    default:
                        Log::warning('kafka-filter:consume Kafka error.', [
                            'topic' => $topic,
                            'err' => $message->err,
                            'error' => $message->errstr(),
                        ]);
                        $this->warn("Kafka error: {$message->errstr()}");
                        break;
                }

                if ($runOnce) {
                    break;
                }
            }
        } finally {
            $consumer->unsubscribe();
            $consumer->close();
        }

        return self::SUCCESS;
    }

    protected function registerSignalHandlers(): void
    {
        if (! function_exists('pcntl_signal')) {
            return;
        }

        $stop = function (): void {
            $this->shouldRun = false;
            $this->info('Shutting down kafka-filter:consume gracefully...');
        };

        pcntl_signal(SIGTERM, $stop);
        pcntl_signal(SIGINT, $stop);
    }
}
