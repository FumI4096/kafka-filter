<?php

namespace Mimon\KafkaFilter\Tests\Unit;

use Illuminate\Cache\ArrayStore;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Config\Repository as ConfigRepository;
use Illuminate\Container\Container;
use Illuminate\Database\Capsule\Manager as Capsule;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Facade;
use Mimon\KafkaFilter\Models\KafkaFilterRule;
use Mimon\KafkaFilter\Services\KafkaFilterEngine;
use Mimon\KafkaFilter\Services\KafkaFilterManager;
use Mimon\KafkaFilter\Services\KafkaFilterSyncHandler;
use PHPUnit\Framework\TestCase;

class KafkaFilterSyncHandlerTest extends TestCase
{
    private Capsule $capsule;

    private ConfigRepository $config;

    private CacheRepository $cache;

    private KafkaFilterManager $manager;

    private KafkaFilterSyncHandler $handler;

    protected function setUp(): void
    {
        parent::setUp();

        $container = new Container();
        Container::setInstance($container);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($container);

        $this->config = new ConfigRepository([
            'app' => [
                'env' => 'production',
                'url' => 'https://mis.cfnr.uplb.edu.ph',
            ],
            'kafka-filter' => [
                'table_name' => 'kafka_filter_rules',
                'cache_ttl' => 60,
                'unmatched_topic_behavior' => 'allow_all',
                'sync' => [
                    'enabled' => true,
                    'brokers' => '172.16.70.171:9092',
                    'topic' => 'CLS.LIVE.kafka-filters',
                    'app_code' => 'CFNR_L',
                    'group_id' => null,
                    'auto_offset_reset' => 'earliest',
                ],
            ],
        ]);
        $container->instance('config', $this->config);

        $this->cache = new CacheRepository(new ArrayStore());
        $container->instance('cache', $this->cache);
        $container->instance('cache.store', $this->cache);

        $this->capsule = new Capsule($container);
        $this->capsule->addConnection([
            'driver' => 'sqlite',
            'database' => ':memory:',
            'prefix' => '',
        ]);
        $this->capsule->setAsGlobal();
        $this->capsule->bootEloquent();
        $container->instance('db', $this->capsule->getDatabaseManager());

        $this->capsule->schema()->create('kafka_filter_rules', function (Blueprint $table): void {
            $table->id();
            $table->string('name');
            $table->string('topic')->index();
            $table->text('description')->nullable();
            $table->string('match_mode', 10)->default('all');
            $table->json('filter_rules')->nullable();
            $table->json('allowed_fields')->nullable();
            $table->boolean('filter_nested_arrays')->default(true);
            $table->boolean('is_active')->default(true)->index();
            $table->integer('priority')->default(0)->index();
            $table->string('source', 20)->default('local')->index();
            $table->unsignedBigInteger('remote_rule_id')->nullable()->index();
            $table->boolean('is_overridden')->default(false);
            $table->timestamps();
        });

        $this->manager = new KafkaFilterManager(new KafkaFilterEngine());
        $this->handler = new KafkaFilterSyncHandler($this->manager);
    }

    public function test_resolves_app_code_based_default_consumer_group_id(): void
    {
        $this->assertSame('CFNR_L.kafka-filter-sync', $this->handler->resolveGroupId());
        $this->assertSame('PLAYPULSE.kafka-filter-sync', $this->handler->resolveGroupId('playpulse'));

        $this->config->set('kafka-filter.sync.group_id', 'custom-explicit-group');
        $this->assertSame('custom-explicit-group', $this->handler->resolveGroupId());
    }

    public function test_ignores_unrelated_events_and_other_app_codes(): void
    {
        $ignoredEvent = $this->handler->handleMessage([
            'event' => 'SOME_OTHER_EVENT',
            'app_code' => 'CFNR_L',
            'rules' => [],
        ]);
        $this->assertFalse($ignoredEvent['applied']);
        $this->assertSame('ignored_event', $ignoredEvent['reason']);

        $otherApp = $this->handler->handleMessage([
            'event' => KafkaFilterSyncHandler::EVENT_RULES_SYNCED,
            'app_code' => 'PLAYPULSE',
            'rules' => [
                [
                    'remote_rule_id' => 99,
                    'name' => 'PlayPulse Rule',
                    'topic' => 'HR_APP.LIVE.personnel',
                    'match_mode' => 'all',
                    'filter_rules' => [],
                    'allowed_fields' => ['id'],
                ],
            ],
        ]);
        $this->assertFalse($otherApp['applied']);
        $this->assertSame('app_code_mismatch', $otherApp['reason']);
        $this->assertSame(0, KafkaFilterRule::query()->count());
    }

    public function test_syncs_cls_snapshot_atomically_preserves_local_rules_busts_cache_and_enforces_unified_priority(): void
    {
        // Existing local rule (priority 20)
        $localRule = KafkaFilterRule::query()->create([
            'name' => 'Local Fallback Rule',
            'topic' => 'HR_APP.LIVE.personnel',
            'match_mode' => 'all',
            'filter_rules' => [],
            'allowed_fields' => ['id', 'email'],
            'filter_nested_arrays' => true,
            'is_active' => true,
            'priority' => 20,
            'source' => KafkaFilterRule::SOURCE_LOCAL,
        ]);

        // Stale CLS rule that should be replaced
        KafkaFilterRule::query()->create([
            'name' => 'Stale CLS Rule',
            'topic' => 'HR_APP.LIVE.old_topic',
            'match_mode' => 'all',
            'filter_rules' => [],
            'allowed_fields' => ['id'],
            'filter_nested_arrays' => true,
            'is_active' => true,
            'priority' => 1,
            'source' => KafkaFilterRule::SOURCE_CLS,
            'remote_rule_id' => 1,
        ]);

        // Warm the cache for HR_APP.LIVE.personnel before sync
        $preSync = $this->manager->apply('HR_APP.LIVE.personnel', [
            'id' => 7,
            'emp_no' => '2026-0007',
            'email' => 'dev@up.edu.ph',
            'is_active' => 1,
        ]);
        $this->assertSame(['id' => 7, 'email' => 'dev@up.edu.ph'], $preSync);

        // Apply incoming CLS snapshot with higher priority (priority 5)
        $result = $this->handler->handleMessage([
            'event' => KafkaFilterSyncHandler::EVENT_RULES_SYNCED,
            'schema_version' => 1,
            'app_code' => 'cfnr-l', // tests normalization
            'rules' => [
                [
                    'remote_rule_id' => 14,
                    'name' => 'Active CFNR Personnel',
                    'topic' => 'HR_APP.LIVE.personnel',
                    'match_mode' => 'all',
                    'filter_rules' => [
                        ['field' => 'is_active', 'operator' => 'greater_than', 'value' => '0'],
                        ['field' => 'work_experience.*.agency', 'operator' => 'has', 'value' => 'CFNR'],
                    ],
                    'allowed_fields' => ['id', 'emp_no', 'work_experience.*.position'],
                    'filter_nested_arrays' => true,
                    'is_active' => true,
                    'priority' => 5,
                    'is_overridden' => true,
                ],
            ],
        ]);

        $this->assertTrue($result['applied']);
        $this->assertSame(1, $result['synced_count']);

        // Local rule preserved; stale CLS rule removed; new CLS rule inserted
        $this->assertTrue(KafkaFilterRule::query()->whereKey($localRule->id)->exists());
        $this->assertSame(0, KafkaFilterRule::query()->where('topic', 'HR_APP.LIVE.old_topic')->count());

        $syncedRule = KafkaFilterRule::query()->where('source', KafkaFilterRule::SOURCE_CLS)->first();
        $this->assertNotNull($syncedRule);
        $this->assertTrue($syncedRule->isSyncedFromCls());
        $this->assertFalse($localRule->fresh()->isSyncedFromCls());
        $this->assertSame(14, $syncedRule->remote_rule_id);
        $this->assertTrue($syncedRule->is_overridden);

        // Cache was busted: priority 5 CLS rule now runs before priority 20 local rule
        $postSync = $this->manager->apply('HR_APP.LIVE.personnel', [
            'id' => 7,
            'emp_no' => '2026-0007',
            'email' => 'dev@up.edu.ph',
            'is_active' => 1,
            'work_experience' => [
                'record-1' => ['agency' => 'UPLB CFNR', 'position' => 'Instructor'],
                'record-2' => ['agency' => 'Other Unit', 'position' => 'Clerk'],
            ],
        ]);

        $this->assertSame([
            'id' => 7,
            'emp_no' => '2026-0007',
            'work_experience' => [
                'record-1' => ['position' => 'Instructor'],
            ],
        ], $postSync);

        // Empty snapshot removes CLS rules cleanly while preserving local rule
        $cleared = $this->handler->handleMessage([
            'event' => KafkaFilterSyncHandler::EVENT_RULES_SYNCED,
            'schema_version' => 1,
            'app_code' => 'CFNR_L',
            'rules' => [],
        ]);

        $this->assertTrue($cleared['applied']);
        $this->assertSame(0, $cleared['synced_count']);
        $this->assertSame(0, KafkaFilterRule::query()->where('source', KafkaFilterRule::SOURCE_CLS)->count());
        $this->assertSame(1, KafkaFilterRule::query()->where('source', KafkaFilterRule::SOURCE_LOCAL)->count());
    }
}
