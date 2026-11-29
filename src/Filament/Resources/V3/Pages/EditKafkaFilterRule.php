<?php

namespace Mimon\KafkaFilter\Filament\Resources\V3\Pages;

use Filament\Actions\DeleteAction;
use Filament\Resources\Pages\EditRecord;
use Mimon\KafkaFilter\Filament\Resources\V3\KafkaFilterRuleResource;

class EditKafkaFilterRule extends EditRecord
{
    protected static string $resource = KafkaFilterRuleResource::class;

    protected function getHeaderActions(): array
    {
        return [
            DeleteAction::make(),
        ];
    }
}
