<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Azizdev\MicroRabbit\Attributes\MicroConfig;
use Azizdev\MicroRabbit\Models\MicroOutbox;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\Publisher;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Services\RetryStrategy;
use Azizdev\MicroRabbit\Tests\TestCase;

class CoreStructureTest extends TestCase
{
    public function test_consume_event_attribute_keeps_constructor_values(): void
    {
        $attribute = new ConsumeEvent('orders.created', 'micro_events', 'orders_main');

        $this->assertSame('orders.created', $attribute->routingKey);
        $this->assertSame('micro_events', $attribute->exchange);
        $this->assertSame('orders_main', $attribute->queue);
    }

    public function test_micro_config_attribute_keeps_constructor_values(): void
    {
        $attribute = new MicroConfig(tries: 5, delayMs: 3000, retry: false);

        $this->assertSame(5, $attribute->tries);
        $this->assertSame(3000, $attribute->delayMs);
        $this->assertFalse($attribute->retry);
    }

    public function test_micro_outbox_model_table_and_casts_are_defined(): void
    {
        $model = new MicroOutbox;

        $this->assertSame('micro_outbox', $model->getTable());
        $this->assertSame('array', $model->getCasts()['payload'] ?? null);
    }

    public function test_service_provider_registers_core_singletons(): void
    {
        $this->assertInstanceOf(RabbitMQConnection::class, $this->app->make(RabbitMQConnection::class));
        $this->assertInstanceOf(Metrics::class, $this->app->make(Metrics::class));
        $this->assertInstanceOf(RetryStrategy::class, $this->app->make(RetryStrategy::class));
        $this->assertInstanceOf(Publisher::class, $this->app->make('micro-rabbit'));
    }
}

