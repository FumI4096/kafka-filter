<?php

namespace Mimon\KafkaFilter\Filament\Resources\V4\Pages;

use Filament\Resources\Pages\ListRecords;
use Mimon\KafkaFilter\Filament\Resources\V4\KafkaFilterRuleResource;

class ListKafkaFilterRules extends ListRecords
{
    protected static string $resource = KafkaFilterRuleResource::class;

    protected function getHeaderActions(): array
    {
        return [];
    }
}
