<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Events\MetricRecorded;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Tests\TestCase;
use Illuminate\Support\Facades\Event;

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

    public function test_events_are_dispatched_when_metric_is_recorded(): void
    {
        Event::fake([MetricRecorded::class]);

        /** @var Metrics $metrics */
        $metrics = $this->app->make(Metrics::class);
        $metrics->increment('publish_success', 1, ['queue' => 'bench_main']);

        Event::assertDispatched(MetricRecorded::class, function (MetricRecorded $event): bool {
            return $event->metric === 'publish_success'
                && $event->value === 1
                && ($event->tags['queue'] ?? null) === 'bench_main';
        });
    }

    public function test_disabled_monitoring_returns_defaults_without_mutation(): void
    {
        config()->set('micro-rabbitmq.monitoring.enabled', false);

        /** @var Metrics $metrics */
        $metrics = $this->app->make(Metrics::class);

        $this->assertSame(0, $metrics->increment('anything'));
        $this->assertSame(0, $metrics->gauge('anything_else', 55));
        $this->assertSame(777, $metrics->get('missing_metric', [], 777));
    }
}
