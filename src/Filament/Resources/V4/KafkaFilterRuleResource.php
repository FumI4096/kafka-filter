<?php

namespace Mimon\KafkaFilter\Filament\Resources\V4;

use BackedEnum;
use Filament\Actions\Action;
use Filament\Actions\BulkActionGroup;
use Filament\Actions\DeleteAction;
use Filament\Actions\DeleteBulkAction;
use Filament\Actions\EditAction;
use Filament\Resources\Resource;
use Filament\Schemas\Schema;
use Filament\Tables\Table;
use Illuminate\Database\Eloquent\Collection as EloquentCollection;
use Illuminate\Database\Eloquent\Model;
use Mimon\KafkaFilter\Filament\KafkaFilterPlugin;
use Mimon\KafkaFilter\Filament\Resources\V4\Pages\CreateKafkaFilterRule;
use Mimon\KafkaFilter\Filament\Resources\V4\Pages\EditKafkaFilterRule;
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

    public static function isReadOnlyMode(): bool
    {
        return KafkaFilterPlugin::get()->isReadOnly();
    }

    public static function canCreate(): bool
    {
        if (static::isReadOnlyMode()) {
            return false;
        }

        return parent::canCreate();
    }

    public static function canEdit(Model $record): bool
    {
        if (static::isReadOnlyMode() || ($record instanceof KafkaFilterRule && $record->isSyncedRemotely())) {
            return false;
        }

        return parent::canEdit($record);
    }

    public static function canDelete(Model $record): bool
    {
        if (static::isReadOnlyMode() || ($record instanceof KafkaFilterRule && $record->isSyncedRemotely())) {
            return false;
        }

        return parent::canDelete($record);
    }

    public static function canDeleteAny(): bool
    {
        if (static::isReadOnlyMode()) {
            return false;
        }

        return parent::canDeleteAny();
    }

    public static function form(Schema $schema): Schema
    {
        return $schema->components(KafkaFilterSchemaBuilder::formComponents());
    }

    public static function table(Table $table): Table
    {
        return $table
            ->columns(KafkaFilterSchemaBuilder::tableColumns())
            ->defaultSort('priority')
            ->recordActions([
                KafkaFilterSchemaBuilder::makeTestAction(Action::class),
                EditAction::make()
                    ->visible(static fn (KafkaFilterRule $record): bool => ! static::isReadOnlyMode() && ! $record->isSyncedRemotely()),
                DeleteAction::make()
                    ->visible(static fn (KafkaFilterRule $record): bool => ! static::isReadOnlyMode() && ! $record->isSyncedRemotely()),
            ])
            ->toolbarActions(static::isReadOnlyMode() ? [] : [
                BulkActionGroup::make([
                    DeleteBulkAction::make()
                        ->action(function (EloquentCollection $records): void {
                            $records
                                ->reject(static fn (Model $record): bool => $record instanceof KafkaFilterRule && $record->isSyncedRemotely())
                                ->each(static fn (Model $record) => $record->delete());
                        }),
                ]),
            ]);
    }

    public static function getPages(): array
    {
        return [
            'index' => ListKafkaFilterRules::route('/'),
            'create' => CreateKafkaFilterRule::route('/create'),
            'edit' => EditKafkaFilterRule::route('/{record}/edit'),
        ];
    }
}
