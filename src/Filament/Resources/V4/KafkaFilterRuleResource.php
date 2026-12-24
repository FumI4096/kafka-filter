<?php

namespace Mimon\KafkaFilter\Filament\Resources\V4;

use BackedEnum;
use Filament\Actions\Action;
use Filament\Resources\Resource;
use Filament\Tables\Table;
use Illuminate\Database\Eloquent\Model;
use Mimon\KafkaFilter\Filament\KafkaFilterPlugin;
use Mimon\KafkaFilter\Filament\Resources\V4\Pages\ListKafkaFilterRules;
use Mimon\KafkaFilter\Filament\Support\KafkaFilterSchemaBuilder;
use Mimon\KafkaFilter\Models\KafkaFilterRule;
use UnitEnum;

class KafkaFilterRuleResource extends Resource
{
    protected static ?string $model = KafkaFilterRule::class;

    protected static ?string $slug = 'kafka-filter-rules';

    public static function getNavigationIcon(): string|BackedEnum|null
    {
        return 'heroicon-o-funnel';
    }

    public static function getNavigationGroup(): string|UnitEnum|null
    {
        return KafkaFilterPlugin::get()->getNavigationGroup();
    }

    public static function getNavigationLabel(): string
    {
        return KafkaFilterPlugin::get()->getNavigationLabel();
    }

    public static function getNavigationSort(): ?int
    {
        return KafkaFilterPlugin::get()->getNavigationSort();
    }

    public static function canCreate(): bool
    {
        return false;
    }

    public static function canEdit(Model $record): bool
    {
        return false;
    }

    public static function canDelete(Model $record): bool
    {
        return false;
    }

    public static function canDeleteAny(): bool
    {
        return false;
    }

    public static function table(Table $table): Table
    {
        return $table
            ->columns(KafkaFilterSchemaBuilder::tableColumns())
            ->defaultSort('priority')
            ->recordActions([
                KafkaFilterSchemaBuilder::makeTestAction(Action::class),
            ]);
    }

    public static function getPages(): array
    {
        return [
            'index' => ListKafkaFilterRules::route('/'),
        ];
    }
}
