<?php

namespace Mimon\KafkaFilter\Filament\Support;

use Filament\Forms\Components\Repeater;
use Filament\Forms\Components\Select;
use Filament\Forms\Components\TagsInput;
use Filament\Forms\Components\Textarea;
use Filament\Forms\Components\TextInput;
use Filament\Forms\Components\Toggle;
use Filament\Notifications\Notification;
use Filament\Tables\Columns\IconColumn;
use Filament\Tables\Columns\TextColumn;
use Mimon\KafkaFilter\Models\KafkaFilterRule;
use Mimon\KafkaFilter\Services\KafkaFilterEngine;

class KafkaFilterSchemaBuilder
{
    /**
     * Build form components compatible with Filament v3 (Forms\Components\Section)
     * and Filament v4/v5 (Schemas\Components\Section).
     *
     * @return array<int, mixed>
     */
    public static function formComponents(): array
    {
        $isV4OrV5 = class_exists(\Filament\Schemas\Components\Section::class);
        $sectionClass = $isV4OrV5
            ? \Filament\Schemas\Components\Section::class
            : \Filament\Forms\Components\Section::class;

        $suggestedFields = config('kafka-filter.suggested_fields', []);

        return [
            $sectionClass::make('Rule Identity')
                ->description('Target Kafka topic and rule execution priority.')
                ->columns(2)
                ->schema([
                    TextInput::make('name')
                        ->required()
                        ->maxLength(255)
                        ->placeholder('e.g. Faculty ICS Personnel Only'),
                    TextInput::make('topic')
                        ->required()
                        ->maxLength(255)
                        ->placeholder('e.g. HR_APP.personnel or *')
                        ->helperText('Use * to apply as a fallback rule across topics.'),
                    TextInput::make('priority')
                        ->numeric()
                        ->default(0)
                        ->helperText('Lower numbers are evaluated first.'),
                    Toggle::make('is_active')
                        ->label('Active')
                        ->default(true)
                        ->inline(false),
                    Textarea::make('description')
                        ->rows(2)
                        ->columnSpanFull()
                        ->placeholder('Optional notes about which app module or office uses this filter.'),
                ]),

            $sectionClass::make('Row Filter Conditions')
                ->description('Define which incoming Kafka messages should be accepted vs. dropped.')
                ->columns(2)
                ->schema([
                    Select::make('match_mode')
                        ->label('Match Mode')
                        ->options([
                            'all' => 'Match ALL conditions (AND)',
                            'any' => 'Match ANY condition (OR)',
                        ])
                        ->default('all')
                        ->required(),
                    Toggle::make('filter_nested_arrays')
                        ->label('Prune Non-Matching Nested Items')
                        ->helperText('When filtering on paths like appointments.*.office_abbr, remove non-matching appointments from the output.')
                        ->default(true)
                        ->inline(false),
                    Repeater::make('filter_rules')
                        ->label('Conditions')
                        ->columnSpanFull()
                        ->columns(3)
                        ->defaultItems(0)
                        ->addActionLabel('Add Condition')
                        ->schema([
                            TextInput::make('field')
                                ->required()
                                ->placeholder('e.g. appointments.*.category')
                                ->datalist([
                                    'is_active',
                                    'email',
                                    'appointments.*.category',
                                    'appointments.*.office_abbr',
                                    'appointments.*.office_uuid',
                                    'appointments.*.is_office_head',
                                    'appointments.*.is_active',
                                ]),
                            Select::make('operator')
                                ->required()
                                ->default('equals')
                                ->options([
                                    'equals' => 'Equals',
                                    'not_equals' => 'Not Equals',
                                    'in' => 'In List (comma-separated)',
                                    'not_in' => 'Not In List (comma-separated)',
                                    'has' => 'Has / Contains Value',
                                    'contains' => 'Contains',
                                    'starts_with' => 'Starts With',
                                    'greater_than' => 'Greater Than (>)',
                                    'less_than' => 'Less Than (<)',
                                    'is_true' => 'Is True',
                                    'is_false' => 'Is False',
                                    'is_null' => 'Is Null / Empty',
                                    'not_null' => 'Is Not Null / Not Empty',
                                ]),
                            TextInput::make('value')
                                ->placeholder('e.g. faculty or ICS, ICROPS')
                                ->helperText('Ignored for Is True / False / Null operators.'),
                        ]),
                ]),

            $sectionClass::make('Field Projection (Allowlist)')
                ->description('Only these dot-notation fields will be kept; everything else is stripped. Leave empty to keep all fields.')
                ->schema([
                    TagsInput::make('allowed_fields')
                        ->label('Allowed Fields')
                        ->placeholder('Add field path (e.g. emp_no, full_name, appointments.office_abbr)')
                        ->suggestions($suggestedFields)
                        ->helperText('Supports nested paths like appointments.office_abbr or appointments.position_name.'),
                ]),
        ];
    }

    /**
     * @return array<int, mixed>
     */
    public static function tableColumns(): array
    {
        return [
            TextColumn::make('name')
                ->searchable()
                ->sortable()
                ->weight('bold'),
            TextColumn::make('source')
                ->label('Source')
                ->badge()
                ->formatStateUsing(static fn (?string $state, KafkaFilterRule $record): string => $record->isSyncedFromCls()
                    ? ($record->is_overridden ? 'Synced from CLS (Override)' : 'Synced from CLS')
                    : 'Local')
                ->color(static fn (?string $state, KafkaFilterRule $record): string => $record->isSyncedFromCls() ? 'info' : 'gray'),
            TextColumn::make('topic')
                ->searchable()
                ->sortable()
                ->badge()
                ->color('info'),
            TextColumn::make('match_mode')
                ->label('Match')
                ->badge()
                ->formatStateUsing(static fn (?string $state): string => strtoupper((string) ($state ?: 'ALL'))),
            TextColumn::make('filter_rules')
                ->label('Conditions')
                ->formatStateUsing(static fn ($state): string => is_array($state) ? count($state) . ' rule(s)' : '0 rules'),
            TextColumn::make('allowed_fields')
                ->label('Fields')
                ->formatStateUsing(static fn ($state): string => is_array($state) && count($state) > 0
                    ? count($state) . ' allowed'
                    : 'All fields'),
            IconColumn::make('is_active')
                ->label('Active')
                ->boolean(),
            TextColumn::make('priority')
                ->sortable(),
            TextColumn::make('updated_at')
                ->dateTime()
                ->sortable()
                ->toggleable(isToggledHiddenByDefault: true),
        ];
    }

    /**
     * Build a "Test Payload" table action for either Filament v3 or v4/v5.
     *
     * @param  class-string  $actionClass
     */
    public static function makeTestAction(string $actionClass): mixed
    {
        return $actionClass::make('test_payload')
            ->label('Test Payload')
            ->icon('heroicon-o-beaker')
            ->color('gray')
            ->form([
                Textarea::make('sample_json')
                    ->label('Sample Kafka JSON Payload')
                    ->required()
                    ->rows(10)
                    ->default(json_encode([
                        'uuid' => '019bb4cc-b051-7289-bfef-ba748e166fd5',
                        'emp_no' => '2026-00123',
                        'full_name' => 'Juan Dela Cruz',
                        'email' => 'jdelacruz@up.edu.ph',
                        'mobile_number' => '09171234567',
                        'is_active' => true,
                        'appointments' => [
                            [
                                'office_abbr' => 'ICS',
                                'position_name' => 'Assistant Professor I',
                                'category' => 'faculty',
                                'is_active' => true,
                            ],
                            [
                                'office_abbr' => 'OVCA',
                                'position_name' => 'Administrative Officer',
                                'category' => 'admin',
                                'is_active' => true,
                            ],
                        ],
                    ], JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES)),
            ])
            ->action(function (KafkaFilterRule $record, array $data): void {
                $decoded = json_decode((string) ($data['sample_json'] ?? ''), true);

                if (! is_array($decoded)) {
                    Notification::make()
                        ->title('Invalid JSON')
                        ->body('Please provide a valid JSON object.')
                        ->danger()
                        ->send();

                    return;
                }

                $result = app(KafkaFilterEngine::class)->evaluateAndProject(
                    payload: $decoded,
                    conditions: $record->filter_rules ?? [],
                    matchMode: (string) ($record->match_mode ?: 'all'),
                    allowedFields: $record->allowed_fields ?? [],
                    filterNestedArrays: (bool) $record->filter_nested_arrays,
                );

                if ($result === null) {
                    Notification::make()
                        ->title('Dropped by Filter')
                        ->body("Payload did not match rule [{$record->name}].")
                        ->warning()
                        ->send();

                    return;
                }

                Notification::make()
                    ->title('Matched & Projected')
                    ->body(json_encode($result, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES) ?: '{}')
                    ->success()
                    ->persistent()
                    ->send();
            });
    }
}
