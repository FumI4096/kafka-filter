# mimon/kafka-filter

[![Latest Version on Packagist](https://img.shields.io/packagist/v/mimon/kafka-filter.svg?style=flat-square)](https://packagist.org/packages/mimon/kafka-filter)
[![Total Downloads](https://img.shields.io/packagist/dt/mimon/kafka-filter.svg?style=flat-square)](https://packagist.org/packages/mimon/kafka-filter)
[![PHP Version](https://img.shields.io/packagist/dependency-v/mimon/kafka-filter/php?style=flat-square)](https://packagist.org/packages/mimon/kafka-filter)
[![License](https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square)](LICENSE)

Reusable **Filament (v3, v4, and v5)** plugin and Laravel filter engine for filtering incoming Kafka consumer messages (row-level predicates), pruning nested arrays/maps, projecting only allowlisted fields, and optionally syncing filter rules over Kafka.

**Full Documentation & Interactive Setup Generator:** https://fumi4096.github.io/Kafka-docs/

---

## Installation

1. Require the package via Composer:
   ```bash
   composer require mimon/kafka-filter
   ```
2. Publish the config and migrations:
   ```bash
   php artisan vendor:publish --tag=kafka-filter-config
   php artisan vendor:publish --tag=kafka-filter-migrations
   php artisan migrate
   ```
3. Register the plugin in your Filament `PanelProvider` (works identically in Filament v3, v4, and v5):
   ```php
   use Mimon\KafkaFilter\Filament\KafkaFilterPlugin;

   public function panel(Panel $panel): Panel
   {
       return $panel
           ->plugin(
               KafkaFilterPlugin::make()
                   ->navigationGroup('Kafka')
                   ->navigationLabel('Kafka Filter Rules')
                   ->navigationSort(50)
                   // ->readOnly() // Optional: lock UI to read-only consumer mode
           );
   }
   ```

## Usage in Your Kafka Consumer

```php
use Mimon\KafkaFilter\Facades\KafkaFilter;
use Mimon\KafkaFilter\Support\FilterableKafkaConsumer;

// Option 1: Direct call inside any consumer
$filtered = KafkaFilter::apply($topic, $payload);
if ($filtered === null) {
    return; // Dropped — did not match active filter rules
}

// Option 2: Wrapper for mateusjunges/laravel-kafka
$consumer = Kafka::consumer(['orders.events'])
    ->withHandler(FilterableKafkaConsumer::wrap(function (array $filtered, $message) {
        // $filtered contains only matching records and allowed fields
    }))
    ->build();
```

## Standalone vs. Consumer Mode

- **Standalone Mode (`KAFKA_FILTER_MODE=standalone`, default)**: Full Filament CRUD for managing local filter rules directly inside your app—no external control plane required.
- **Consumer Mode (`KAFKA_FILTER_MODE=consumer` or `KafkaFilterPlugin::make()->readOnly()`)**: Locks the Filament table to a read-only viewer and syncs rules live from a remote control plane via:
  ```bash
  php artisan kafka-filter:consume
  ```

## License

MIT © 2026 Mimon (FumI4096). See [LICENSE](LICENSE).
