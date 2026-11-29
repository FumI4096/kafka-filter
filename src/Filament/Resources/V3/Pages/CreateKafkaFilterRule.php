<?php

namespace Mimon\KafkaFilter\Filament\Resources\V3\Pages;

use Filament\Resources\Pages\CreateRecord;
use Mimon\KafkaFilter\Filament\Resources\V3\KafkaFilterRuleResource;

class CreateKafkaFilterRule extends CreateRecord
{
    protected static string $resource = KafkaFilterRuleResource::class;
}
