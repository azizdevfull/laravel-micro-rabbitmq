<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Exceptions\DoNotRetryException;
use Azizdev\MicroRabbit\Services\RetryStrategy;
use Azizdev\MicroRabbit\Tests\TestCase;
use RuntimeException;

class RetryStrategyTest extends TestCase
{
    public function test_smoke_retry_decision_and_delay_are_expected(): void
    {
        config()->set('micro-rabbitmq.retry.backoff_multiplier', 2.0);
        config()->set('micro-rabbitmq.retry.jitter_ms', 0);
        config()->set('micro-rabbitmq.retry.max_delay_ms', 300000);
        config()->set('micro-rabbitmq.retry.non_retryable_exceptions', []);

        /** @var RetryStrategy $strategy */
        $strategy = $this->app->make(RetryStrategy::class);
        $handlerConfig = [
            'isRetryEnabled' => true,
            'maxRetries' => 3,
            'retryDelay' => 1000,
        ];

        $this->assertTrue($strategy->shouldRetry(new RuntimeException('transient'), $handlerConfig, 0));
        $this->assertSame(1000, $strategy->nextDelayMs(0, 1000));
        $this->assertSame(2000, $strategy->nextDelayMs(1, 1000));
    }

    public function test_load_backoff_is_bounded_under_many_attempts(): void
    {
        config()->set('micro-rabbitmq.retry.backoff_multiplier', 2.0);
        config()->set('micro-rabbitmq.retry.jitter_ms', 0);
        config()->set('micro-rabbitmq.retry.max_delay_ms', 5000);

        /** @var RetryStrategy $strategy */
        $strategy = $this->app->make(RetryStrategy::class);

        $previous = 0;
        for ($attempt = 0; $attempt < 100; $attempt++) {
            $delay = $strategy->nextDelayMs($attempt, 100);
            $this->assertLessThanOrEqual(5000, $delay);
            $this->assertGreaterThanOrEqual($previous, $delay);
            $previous = $delay;
        }
    }

    public function test_chaos_non_retryable_exceptions_stop_retries(): void
    {
        config()->set('micro-rabbitmq.retry.non_retryable_exceptions', [
            DoNotRetryException::class,
        ]);

        /** @var RetryStrategy $strategy */
        $strategy = $this->app->make(RetryStrategy::class);
        $handlerConfig = [
            'isRetryEnabled' => true,
            'maxRetries' => 5,
            'retryDelay' => 1000,
        ];

        $exception = new DoNotRetryException('fatal');
        $this->assertFalse($strategy->shouldRetry($exception, $handlerConfig, 0));
        $this->assertStringContainsString('Qayta urinilmaydigan', $strategy->noRetryReason($exception, $handlerConfig, 0));
    }

    public function test_retry_is_disabled_when_handler_config_turns_it_off(): void
    {
        /** @var RetryStrategy $strategy */
        $strategy = $this->app->make(RetryStrategy::class);

        $handlerConfig = [
            'isRetryEnabled' => false,
            'maxRetries' => 10,
            'retryDelay' => 1000,
        ];

        $this->assertFalse($strategy->shouldRetry(new RuntimeException('boom'), $handlerConfig, 0));
        $this->assertSame("Retry o'chirilgan", $strategy->noRetryReason(new RuntimeException('boom'), $handlerConfig, 0));
    }

    public function test_retry_stops_after_max_retries_is_reached(): void
    {
        /** @var RetryStrategy $strategy */
        $strategy = $this->app->make(RetryStrategy::class);

        $handlerConfig = [
            'isRetryEnabled' => true,
            'maxRetries' => 2,
            'retryDelay' => 1000,
        ];

        $this->assertTrue($strategy->shouldRetry(new RuntimeException('first'), $handlerConfig, 1));
        $this->assertFalse($strategy->shouldRetry(new RuntimeException('done'), $handlerConfig, 2));
        $this->assertSame('Limit tugadi', $strategy->noRetryReason(new RuntimeException('done'), $handlerConfig, 2));
    }

    public function test_next_delay_applies_jitter_within_configured_boundaries(): void
    {
        config()->set('micro-rabbitmq.retry.backoff_multiplier', 1.0);
        config()->set('micro-rabbitmq.retry.max_delay_ms', 1000);
        config()->set('micro-rabbitmq.retry.jitter_ms', 50);

        /** @var RetryStrategy $strategy */
        $strategy = $this->app->make(RetryStrategy::class);

        $delay = $strategy->nextDelayMs(0, 100);
        $this->assertGreaterThanOrEqual(100, $delay);
        $this->assertLessThanOrEqual(150, $delay);
    }
}
