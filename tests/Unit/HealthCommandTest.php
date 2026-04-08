<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Tests\TestCase;
use Illuminate\Support\Facades\DB;
use PhpAmqpLib\Channel\AMQPChannel;

class HealthCommandTest extends TestCase
{
    public function test_health_reports_alerts_and_dlq_sizes(): void
    {
        DB::table('micro_outbox')->insert([
            [
                'exchange' => 'micro_events',
                'routing_key' => 'orders.created',
                'payload' => json_encode(['id' => 1]),
                'attempts' => 0,
                'error_message' => null,
                'created_at' => now(),
                'updated_at' => now(),
            ],
            [
                'exchange' => 'micro_events',
                'routing_key' => 'orders.created',
                'payload' => json_encode(['id' => 2]),
                'attempts' => 4,
                'error_message' => 'failed',
                'created_at' => now(),
                'updated_at' => now(),
            ],
        ]);

        $this->writeEventsCache([
            [
                'routing_key' => 'orders.created',
                'exchange' => 'micro_events',
                'queue' => 'orders_main',
                'class' => 'Tests\\Fake',
                'config' => ['maxRetries' => 3, 'retryDelay' => 1000, 'isRetryEnabled' => true, 'hasRules' => false],
            ],
        ]);

        config()->set('micro-rabbitmq.features.outbox.max_attempts', 3);
        config()->set('micro-rabbitmq.monitoring.alert_outbox_backlog_threshold', 1);
        config()->set('micro-rabbitmq.monitoring.alert_outbox_blocked_threshold', 1);
        config()->set('micro-rabbitmq.monitoring.alert_failed_queue_threshold', 1);
        config()->set('micro-rabbitmq.monitoring.alert_publish_timeout_count_threshold', 1);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())
            ->method('queue_declare')
            ->with('orders_main_failed', false, true, false, false)
            ->willReturn(['orders_main_failed', 3, 0]);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->expects($this->once())->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $metrics = new HealthMetricsSpy(5);
        $this->app->instance(RabbitMQConnection::class, $connection);
        $this->app->instance(Metrics::class, $metrics);

        $this->artisan('micro:health')
            ->expectsOutputToContain('Outbox backlog: 1')
            ->expectsOutputToContain('Outbox blocked: 1')
            ->expectsOutputToContain('DLQ orders_main_failed: 3')
            ->expectsOutputToContain('Publish timeout count (TTL oynasi): 5')
            ->assertSuccessful();

        $this->assertSame(1, $metrics->gauges['outbox_backlog'] ?? null);
        $this->assertSame(1, $metrics->gauges['outbox_blocked'] ?? null);
        $this->assertSame(3, $metrics->gauges['dlq_total_size'] ?? null);

        $this->assertContains('alert_outbox_backlog', $metrics->increments);
        $this->assertContains('alert_outbox_blocked', $metrics->increments);
        $this->assertContains('alert_dlq_size', $metrics->increments);
        $this->assertContains('alert_publish_timeout', $metrics->increments);
    }

    public function test_health_warns_when_no_queues_can_be_resolved(): void
    {
        $this->writeEventsCache([]);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->expects($this->never())->method('connect');

        $metrics = new HealthMetricsSpy(0);
        $this->app->instance(RabbitMQConnection::class, $connection);
        $this->app->instance(Metrics::class, $metrics);

        $this->artisan('micro:health')
            ->expectsOutputToContain("DLQ tekshiruvi uchun navbat topilmadi")
            ->assertSuccessful();
    }
}

class HealthMetricsSpy extends Metrics
{
    /** @var array<string, int|float> */
    public array $gauges = [];

    /** @var array<int, string> */
    public array $increments = [];

    public function __construct(private readonly int $publishTimeoutCount)
    {
    }

    public function increment(string $metric, int $by = 1, array $tags = []): int|float
    {
        $this->increments[] = $metric;

        return $by;
    }

    public function gauge(string $metric, int|float $value, array $tags = []): int|float
    {
        $this->gauges[$metric] = $value;

        return $value;
    }

    public function get(string $metric, array $tags = [], int|float $default = 0): int|float
    {
        if ($metric === 'publish_timeout') {
            return $this->publishTimeoutCount;
        }

        return $default;
    }
}

