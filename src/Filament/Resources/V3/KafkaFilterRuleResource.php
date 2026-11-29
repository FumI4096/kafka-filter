<?php

namespace Mimon\KafkaFilter\Filament\Resources\V3;

use Filament\Forms\Form;
use Filament\Resources\Resource;
use Filament\Tables\Actions\Action;
use Filament\Tables\Actions\BulkActionGroup;
use Filament\Tables\Actions\DeleteAction;
use Filament\Tables\Actions\DeleteBulkAction;
use Filament\Tables\Actions\EditAction;
use Filament\Tables\Table;
use Mimon\KafkaFilter\Filament\KafkaFilterPlugin;
use Mimon\KafkaFilter\Filament\Resources\V3\Pages\CreateKafkaFilterRule;
use Mimon\KafkaFilter\Filament\Resources\V3\Pages\EditKafkaFilterRule;
use Mimon\KafkaFilter\Filament\Resources\V3\Pages\ListKafkaFilterRules;
use Mimon\KafkaFilter\Filament\Support\KafkaFilterSchemaBuilder;
use Mimon\KafkaFilter\Models\KafkaFilterRule;

class KafkaFilterRuleResource extends Resource
{
    protected static ?string $model = KafkaFilterRule::class;

    protected static ?string $slug = 'kafka-filter-rules';

    protected static ?string $navigationIcon = 'heroicon-o-funnel';

    public static function getNavigationGroup(): ?string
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

    public static function form(Form $form): Form
    {
        return $form->schema(KafkaFilterSchemaBuilder::formComponents());
    }

    public static function table(Table $table): Table
    {
        return $table
            ->columns(KafkaFilterSchemaBuilder::tableColumns())
            ->defaultSort('priority')
            ->actions([
                KafkaFilterSchemaBuilder::makeTestAction(Action::class),
                EditAction::make(),
                DeleteAction::make(),
            ])
            ->bulkActions([
                BulkActionGroup::make([
                    DeleteBulkAction::make(),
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
