<?php

namespace Mimon\KafkaFilter\Services;

use Illuminate\Support\Arr;

class KafkaFilterEngine
{
    /**
     * Evaluate a rule's conditions against a payload and project allowed fields.
     * Returns null when the payload does not satisfy the filter conditions.
     *
     * @param  array<string, mixed>  $payload
     * @param  array<int, array<string, mixed>>  $conditions
     * @param  array<int, string>  $allowedFields
     * @return array<string, mixed>|null
     */
    public function evaluateAndProject(
        array $payload,
        array $conditions = [],
        string $matchMode = 'all',
        array $allowedFields = [],
        bool $filterNestedArrays = true
    ): ?array {
        if (! $this->matches($payload, $conditions, $matchMode)) {
            return null;
        }

        if ($filterNestedArrays && ! empty($conditions)) {
            $payload = $this->pruneNestedArrays($payload, $conditions, $matchMode);
        }

        return $this->projectFields($payload, $allowedFields);
    }

    /**
     * Determine whether a payload satisfies the configured conditions.
     *
     * @param  array<string, mixed>  $payload
     * @param  array<int, array<string, mixed>>  $conditions
     */
    public function matches(array $payload, array $conditions, string $matchMode = 'all'): bool
    {
        $conditions = array_values(array_filter(
            $conditions,
            static fn ($c): bool => is_array($c) && ! empty($c['field']) && ! empty($c['operator'])
        ));

        if (empty($conditions)) {
            return true;
        }

        $matchAll = strtolower($matchMode) !== 'any';

        foreach ($conditions as $condition) {
            $passed = $this->evaluateCondition($payload, $condition);

            if ($matchAll && ! $passed) {
                return false;
            }

            if (! $matchAll && $passed) {
                return true;
            }
        }

        return $matchAll;
    }

    /**
     * Project only the allowlisted dot-notation field paths from a payload.
     * Supports flat paths ("emp_no"), nested list paths ("appointments.office_abbr"),
     * and explicit wildcard segments for lists & dynamic keyed maps ("work_experience.*.position").
     *
     * @param  array<string, mixed>  $payload
     * @param  array<int, string>  $allowedFields
     * @return array<string, mixed>
     */
    public function projectFields(array $payload, array $allowedFields): array
    {
        $allowedFields = array_values(array_unique(array_filter(array_map(
            static fn ($field): string => trim((string) $field),
            $allowedFields
        ))));

        if (empty($allowedFields)) {
            return $payload;
        }

        $projected = [];

        foreach ($allowedFields as $path) {
            $segments = array_values(array_filter(explode('.', $path), static fn ($s) => $s !== ''));
            if (empty($segments)) {
                continue;
            }

            $extracted = $this->extractPath($payload, $segments);
            if ($extracted !== []) {
                $projected = array_replace_recursive($projected, $extracted);
            }
        }

        return $projected;
    }

    /**
     * Evaluate a single condition against the payload (including wildcard array/map paths).
     *
     * @param  array<string, mixed>  $payload
     * @param  array<string, mixed>  $condition
     */
    protected function evaluateCondition(array $payload, array $condition): bool
    {
        $field = (string) ($condition['field'] ?? '');
        $operator = (string) ($condition['operator'] ?? 'equals');
        $expected = $condition['value'] ?? null;

        if (str_contains($field, '.*.')) {
            [$arrayPath, $subPath] = explode('.*.', $field, 2);
            $items = Arr::get($payload, $arrayPath);

            if (! is_array($items) || empty($items)) {
                return false;
            }

            foreach ($items as $item) {
                if (is_array($item) && $this->compareValues(Arr::get($item, $subPath), $operator, $expected)) {
                    return true;
                }
            }

            return false;
        }

        return $this->compareValues(Arr::get($payload, $field), $operator, $expected);
    }

    /**
     * Prune elements inside nested list arrays or keyed maps that fail array-targeted conditions.
     *
     * @param  array<string, mixed>  $payload
     * @param  array<int, array<string, mixed>>  $conditions
     * @return array<string, mixed>
     */
    protected function pruneNestedArrays(array $payload, array $conditions, string $matchMode): array
    {
        $grouped = [];

        foreach ($conditions as $condition) {
            $field = (string) ($condition['field'] ?? '');
            if (! str_contains($field, '.*.')) {
                continue;
            }

            [$arrayPath, $subPath] = explode('.*.', $field, 2);
            $grouped[$arrayPath][] = [
                'field' => $subPath,
                'operator' => (string) ($condition['operator'] ?? 'equals'),
                'value' => $condition['value'] ?? null,
            ];
        }

        foreach ($grouped as $arrayPath => $subConditions) {
            $items = Arr::get($payload, $arrayPath);
            if (! is_array($items)) {
                continue;
            }

            $filteredItems = array_filter(
                $items,
                fn ($item): bool => is_array($item) && $this->matches($item, $subConditions, $matchMode)
            );

            Arr::set($payload, $arrayPath, array_is_list($items) ? array_values($filteredItems) : $filteredItems);
        }

        return $payload;
    }

    /**
     * Compare an actual payload value against an expected value using the given operator.
     */
    protected function compareValues(mixed $actual, string $operator, mixed $expected): bool
    {
        return match ($operator) {
            'is_true' => filter_var($actual, FILTER_VALIDATE_BOOLEAN, FILTER_NULL_ON_FAILURE) === true,
            'is_false' => filter_var($actual, FILTER_VALIDATE_BOOLEAN, FILTER_NULL_ON_FAILURE) === false,
            'is_null' => $actual === null || $actual === '' || (is_array($actual) && empty($actual)),
            'not_null' => $actual !== null && $actual !== '' && (! is_array($actual) || ! empty($actual)),
            'equals' => $this->scalarsEqual($actual, $expected),
            'not_equals' => ! $this->scalarsEqual($actual, $expected),
            'in' => $this->inList($actual, $expected),
            'not_in' => ! $this->inList($actual, $expected),
            'has', 'contains' => $this->valueHas($actual, $expected),
            'starts_with' => is_scalar($actual) && is_scalar($expected)
                && str_starts_with(strtolower((string) $actual), strtolower((string) $expected)),
            'greater_than' => $this->compareOrdered($actual, $expected, '>'),
            'less_than' => $this->compareOrdered($actual, $expected, '<'),
            default => false,
        };
    }

    protected function valueHas(mixed $actual, mixed $expected): bool
    {
        if (is_array($actual)) {
            $targets = $this->normalizeList($expected);
            $encoded = strtolower((string) json_encode($actual));
            foreach ($targets as $target) {
                foreach ($actual as $item) {
                    if ($this->scalarsEqual($item, $target)) {
                        return true;
                    }
                }
                if (is_scalar($target) && str_contains($encoded, strtolower((string) $target))) {
                    return true;
                }
            }

            return false;
        }

        if (! is_scalar($actual)) {
            return false;
        }

        $actualLower = strtolower((string) $actual);
        $targets = $this->normalizeList($expected);
        if (empty($targets)) {
            return false;
        }

        foreach ($targets as $target) {
            if (is_scalar($target) && str_contains($actualLower, strtolower((string) $target))) {
                return true;
            }
        }

        return false;
    }

    protected function compareOrdered(mixed $actual, mixed $expected, string $direction): bool
    {
        if ($actual === null || $expected === null || is_array($actual) || is_array($expected)) {
            return false;
        }

        if (is_numeric($actual) && is_numeric($expected)) {
            return $direction === '>'
                ? ((float) $actual > (float) $expected)
                : ((float) $actual < (float) $expected);
        }

        $aTime = strtotime((string) $actual);
        $bTime = strtotime((string) $expected);
        if ($aTime !== false && $bTime !== false) {
            return $direction === '>' ? ($aTime > $bTime) : ($aTime < $bTime);
        }

        return $direction === '>'
            ? strcmp((string) $actual, (string) $expected) > 0
            : strcmp((string) $actual, (string) $expected) < 0;
    }

    protected function scalarsEqual(mixed $actual, mixed $expected): bool
    {
        if (is_bool($actual) || is_bool($expected)) {
            $a = filter_var($actual, FILTER_VALIDATE_BOOLEAN, FILTER_NULL_ON_FAILURE);
            $b = filter_var($expected, FILTER_VALIDATE_BOOLEAN, FILTER_NULL_ON_FAILURE);

            return $a !== null && $b !== null && $a === $b;
        }

        if ($actual === null || $expected === null) {
            return $actual === $expected;
        }

        if (! is_scalar($actual) || ! is_scalar($expected)) {
            return $actual === $expected;
        }

        return strtolower(trim((string) $actual)) === strtolower(trim((string) $expected));
    }

    protected function inList(mixed $actual, mixed $expected): bool
    {
        $list = $this->normalizeList($expected);
        if (empty($list)) {
            return false;
        }

        foreach ($list as $candidate) {
            if ($this->scalarsEqual($actual, $candidate)) {
                return true;
            }
        }

        return false;
    }

    /**
     * @return array<int, mixed>
     */
    protected function normalizeList(mixed $value): array
    {
        if (is_array($value)) {
            return array_values($value);
        }

        if (is_string($value)) {
            return array_values(array_filter(
                array_map('trim', explode(',', $value)),
                static fn (string $v): bool => $v !== ''
            ));
        }

        return $value === null ? [] : [$value];
    }

    /**
     * Recursively extract a dot-notation path, supporting wildcard (*) segments,
     * indexed lists, and dynamic keyed associative maps.
     *
     * @param  array<int, string>  $segments
     * @return array<string|int, mixed>
     */
    protected function extractPath(mixed $node, array $segments): array
    {
        if (! is_array($node) || empty($segments)) {
            return [];
        }

        $key = array_shift($segments);

        if ($key === '*') {
            $wildcardResult = [];
            foreach ($node as $index => $item) {
                $sub = empty($segments) ? $item : $this->extractPath($item, $segments);
                if ($sub !== [] && $sub !== null) {
                    $wildcardResult[$index] = $sub;
                }
            }

            return $wildcardResult;
        }

        if (array_is_list($node)) {
            $listResult = [];
            foreach ($node as $index => $item) {
                $sub = $this->extractPath($item, [$key, ...$segments]);
                if ($sub !== []) {
                    $listResult[$index] = $sub;
                }
            }

            return $listResult;
        }

        if (! array_key_exists($key, $node)) {
            return [];
        }

        if (empty($segments)) {
            return [$key => $node[$key]];
        }

        $nested = $this->extractPath($node[$key], $segments);

        return $nested === [] ? [] : [$key => $nested];
    }
}
