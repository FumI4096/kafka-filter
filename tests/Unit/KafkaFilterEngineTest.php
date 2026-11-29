<?php

namespace Mimon\KafkaFilter\Tests\Unit;

use Mimon\KafkaFilter\Services\KafkaFilterEngine;
use PHPUnit\Framework\TestCase;

class KafkaFilterEngineTest extends TestCase
{
    private KafkaFilterEngine $engine;

    protected function setUp(): void
    {
        parent::setUp();
        $this->engine = new KafkaFilterEngine();
    }

    public function test_filters_faculty_and_specific_office_and_projects_allowed_fields(): void
    {
        $payload = [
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
        ];

        $result = $this->engine->evaluateAndProject(
            payload: $payload,
            conditions: [
                ['field' => 'is_active', 'operator' => 'is_true', 'value' => null],
                ['field' => 'appointments.*.category', 'operator' => 'equals', 'value' => 'faculty'],
                ['field' => 'appointments.*.office_abbr', 'operator' => 'in', 'value' => 'ICS, ICROPS'],
            ],
            matchMode: 'all',
            allowedFields: [
                'uuid',
                'emp_no',
                'full_name',
                'email',
                'appointments.office_abbr',
                'appointments.position_name',
            ],
            filterNestedArrays: true,
        );

        $this->assertNotNull($result);
        $this->assertSame('2026-00123', $result['emp_no']);
        $this->assertSame('Juan Dela Cruz', $result['full_name']);
        $this->assertArrayNotHasKey('mobile_number', $result);
        $this->assertArrayNotHasKey('is_active', $result);
        $this->assertCount(1, $result['appointments']);
        $this->assertSame('ICS', $result['appointments'][0]['office_abbr']);
        $this->assertSame('Assistant Professor I', $result['appointments'][0]['position_name']);
        $this->assertArrayNotHasKey('category', $result['appointments'][0]);
    }

    public function test_drops_payload_when_conditions_do_not_match(): void
    {
        $payload = [
            'emp_no' => '2026-00999',
            'is_active' => true,
            'appointments' => [
                [
                    'office_abbr' => 'OVCA',
                    'category' => 'admin',
                ],
            ],
        ];

        $result = $this->engine->evaluateAndProject(
            payload: $payload,
            conditions: [
                ['field' => 'appointments.*.category', 'operator' => 'equals', 'value' => 'faculty'],
            ],
            matchMode: 'all',
            allowedFields: ['emp_no'],
        );

        $this->assertNull($result);
    }

    public function test_supports_any_match_mode_and_empty_allowed_fields_passthrough(): void
    {
        $payload = [
            'emp_no' => '2026-00456',
            'email' => 'maria@up.edu.ph',
            'appointments' => [
                ['office_abbr' => 'ICROPS', 'category' => 'research'],
            ],
        ];

        $result = $this->engine->evaluateAndProject(
            payload: $payload,
            conditions: [
                ['field' => 'appointments.*.category', 'operator' => 'equals', 'value' => 'faculty'],
                ['field' => 'appointments.*.office_abbr', 'operator' => 'equals', 'value' => 'ICROPS'],
            ],
            matchMode: 'any',
            allowedFields: [],
            filterNestedArrays: false,
        );

        $this->assertSame($payload, $result);
    }
}
