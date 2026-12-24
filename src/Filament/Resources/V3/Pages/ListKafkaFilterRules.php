<?php

namespace Mimon\KafkaFilter\Filament\Resources\V3\Pages;

use Filament\Actions\CreateAction;
use Filament\Resources\Pages\ListRecords;
use Mimon\KafkaFilter\Filament\Resources\V3\KafkaFilterRuleResource;

class ListKafkaFilterRules extends ListRecords
{
    protected static string $resource = KafkaFilterRuleResource::class;

    protected function getHeaderActions(): array
    {
        if (KafkaFilterRuleResource::isReadOnlyMode()) {
            return [];
        }

        return [
            CreateAction::make(),
        ];
    }
}
