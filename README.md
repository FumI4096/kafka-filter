# mimon/kafka-filter

Reusable **Filament (v3, v4, and v5)** plugin and Laravel filter engine for filtering incoming Kafka consumer messages (row-level predicates) and projecting only allowlisted fields.

## Installation

1. Require the package via Composer:
   ```bash
   composer require mimon/kafka-filter
   ```
2. Publish the config and migration:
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
    return; // Dropped (e.g., non-faculty or non-matching office)
}

// Option 2: Wrapper for mateusjunges/laravel-kafka
$consumer = Kafka::consumer(['HR_APP.personnel'])
    ->withHandler(FilterableKafkaConsumer::wrap(function (array $filtered, $message) {
        // $filtered contains only matching records and allowed fields
    }))
    ->build();
```
