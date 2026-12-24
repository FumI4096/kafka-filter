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

    public function test_supports_has_greater_than_less_than_and_empty_array_operators(): void
    {
        $payload = [
            'id' => 42,
            'salary' => 55000,
            'hired_at' => '2026-06-15',
            'tags' => ['faculty', 'cfnr'],
            'voluntary_work' => [],
            'email' => 'jdelacruz@up.edu.ph',
        ];

        $matched = $this->engine->evaluateAndProject(
            payload: $payload,
            conditions: [
                ['field' => 'salary', 'operator' => 'greater_than', 'value' => '40000'],
                ['field' => 'salary', 'operator' => 'less_than', 'value' => '80000'],
                ['field' => 'hired_at', 'operator' => 'greater_than', 'value' => '2026-01-01'],
                ['field' => 'tags', 'operator' => 'has', 'value' => 'CFNR'],
                ['field' => 'tags', 'operator' => 'not_null', 'value' => null],
                ['field' => 'voluntary_work', 'operator' => 'is_null', 'value' => null],
                ['field' => 'email', 'operator' => 'has', 'value' => '@up.edu.ph'],
            ],
            matchMode: 'all',
            allowedFields: ['id', 'salary', 'tags'],
        );

        $this->assertSame([
            'id' => 42,
            'salary' => 55000,
            'tags' => ['faculty', 'cfnr'],
        ], $matched);

        $dropped = $this->engine->evaluateAndProject(
            payload: $payload,
            conditions: [
                ['field' => 'voluntary_work', 'operator' => 'not_null', 'value' => null],
            ],
            matchMode: 'all',
            allowedFields: ['id'],
        );

        $this->assertNull($dropped);
    }

    public function test_supports_wildcard_filtering_pruning_and_projection_on_dynamic_keyed_maps(): void
    {
        $payload = [
            'id' => 101,
            'work_experience' => [
                'record-10540' => [
                    'position' => 'University Researcher',
                    'agency' => 'UPLB CFNR',
                    'salary' => 45000,
                ],
                'record-10541' => [
                    'position' => 'Clerk',
                    'agency' => 'External Corp',
                    'salary' => 18000,
                ],
            ],
        ];

        $result = $this->engine->evaluateAndProject(
            payload: $payload,
            conditions: [
                ['field' => 'work_experience.*.agency', 'operator' => 'has', 'value' => 'CFNR'],
            ],
            matchMode: 'all',
            allowedFields: ['id', 'work_experience.*.position', 'work_experience.*.agency'],
            filterNestedArrays: true,
        );

        $this->assertNotNull($result);
        $this->assertSame(101, $result['id']);
        $this->assertArrayHasKey('record-10540', $result['work_experience']);
        $this->assertArrayNotHasKey('record-10541', $result['work_experience']);
        $this->assertSame([
            'position' => 'University Researcher',
            'agency' => 'UPLB CFNR',
        ], $result['work_experience']['record-10540']);
    }
}
