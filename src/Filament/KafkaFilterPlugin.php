<?php

namespace Mimon\KafkaFilter\Filament;

use Filament\Contracts\Plugin;
use Filament\Panel;
use Mimon\KafkaFilter\Filament\Resources\V3\KafkaFilterRuleResource as V3KafkaFilterRuleResource;
use Mimon\KafkaFilter\Filament\Resources\V4\KafkaFilterRuleResource as V4KafkaFilterRuleResource;

class KafkaFilterPlugin implements Plugin
{
    protected string $navigationGroup = 'Kafka';

    protected string $navigationLabel = 'Kafka Filter Rules';

    protected ?int $navigationSort = 50;

    protected ?bool $readOnly = null;

    public static function make(): static
    {
        return app(static::class);
    }

    public static function get(): static
    {
        /** @var static $plugin */
        $plugin = filament(app(static::class)->getId());

        return $plugin;
    }

    public function getId(): string
    {
        return 'mimon-kafka-filter';
    }

    public function navigationGroup(string $group): static
    {
        $this->navigationGroup = $group;

        return $this;
    }

    public function getNavigationGroup(): string
    {
        return $this->navigationGroup;
    }

    public function navigationLabel(string $label): static
    {
        $this->navigationLabel = $label;

        return $this;
    }

    public function getNavigationLabel(): string
    {
        return $this->navigationLabel;
    }

    public function navigationSort(?int $sort): static
    {
        $this->navigationSort = $sort;

        return $this;
    }

    public function getNavigationSort(): ?int
    {
        return $this->navigationSort;
    }

    public function readOnly(bool $condition = true): static
    {
        $this->readOnly = $condition;

        return $this;
    }

    public function isReadOnly(): bool
    {
        if ($this->readOnly !== null) {
            return $this->readOnly;
        }

        return strtolower((string) config('kafka-filter.mode', 'standalone')) === 'consumer';
    }

    public function register(Panel $panel): void
    {
        // Filament v4 & v5 introduced Filament\Schemas\Schema; v3 uses Filament\Forms\Form.
        $resource = class_exists(\Filament\Schemas\Schema::class)
            ? V4KafkaFilterRuleResource::class
            : V3KafkaFilterRuleResource::class;

        $panel->resources([$resource]);
    }

    public function boot(Panel $panel): void
    {
        //
    }
}
