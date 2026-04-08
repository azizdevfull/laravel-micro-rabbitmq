<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Tests\TestCase;

class MetricsTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        config()->set('cache.default', 'array');
        config()->set('micro-rabbitmq.monitoring.enabled', true);
        config()->set('micro-rabbitmq.monitoring.cache_ttl_seconds', 3600);
    }

    public function test_smoke_increment_and_gauge_work(): void
    {
        /** @var Metrics $metrics */
        $metrics = $this->app->make(Metrics::class);

        $metrics->increment('publish_success');
        $metrics->increment('publish_success', 2);
        $metrics->gauge('outbox_backlog', 42);

        $this->assertSame(3, $metrics->get('publish_success'));
        $this->assertSame(42, $metrics->get('outbox_backlog'));
    }

    public function test_load_high_volume_increment_is_counted(): void
    {
        /** @var Metrics $metrics */
        $metrics = $this->app->make(Metrics::class);

        for ($i = 0; $i < 1000; $i++) {
            $metrics->increment('retry_scheduled');
        }

        $this->assertSame(1000, $metrics->get('retry_scheduled'));
    }

    public function test_chaos_tags_are_isolated(): void
    {
        /** @var Metrics $metrics */
        $metrics = $this->app->make(Metrics::class);

        $metrics->increment('dlq_sent', 1, ['queue' => 'orders_failed']);
        $metrics->increment('dlq_sent', 2, ['queue' => 'payments_failed']);

        $this->assertSame(1, $metrics->get('dlq_sent', ['queue' => 'orders_failed']));
        $this->assertSame(2, $metrics->get('dlq_sent', ['queue' => 'payments_failed']));
    }
}

