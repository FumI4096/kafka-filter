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
     * Supports both flat paths ("emp_no") and nested list paths ("appointments.office_abbr" or "appointments.*.office_abbr").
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
            $normalizedPath = str_replace('.*.', '.', $path);
            $segments = array_values(array_filter(explode('.', $normalizedPath), static fn ($s) => $s !== ''));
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
     * Evaluate a single condition against the payload (including wildcard array paths).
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
     * Prune elements inside nested list arrays that fail array-targeted conditions.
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

            $filteredItems = array_values(array_filter(
                $items,
                fn ($item): bool => is_array($item) && $this->matches($item, $subConditions, $matchMode)
            ));

            Arr::set($payload, $arrayPath, $filteredItems);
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
            'is_null' => $actual === null || $actual === '',
            'not_null' => $actual !== null && $actual !== '',
            'equals' => $this->scalarsEqual($actual, $expected),
            'not_equals' => ! $this->scalarsEqual($actual, $expected),
            'in' => $this->inList($actual, $expected),
            'not_in' => ! $this->inList($actual, $expected),
            'contains' => is_scalar($actual) && is_scalar($expected)
                && str_contains(strtolower((string) $actual), strtolower((string) $expected)),
            'starts_with' => is_scalar($actual) && is_scalar($expected)
                && str_starts_with(strtolower((string) $actual), strtolower((string) $expected)),
            default => false,
        };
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
     * Recursively extract a dot-path from nested associative or list arrays.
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
