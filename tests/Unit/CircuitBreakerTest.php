<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\CircuitBreaker;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Tests\TestCase;
use PHPUnit\Framework\Attributes\AllowMockObjectsWithoutExpectations;

#[AllowMockObjectsWithoutExpectations]
class CircuitBreakerTest extends TestCase
{
    private CircuitBreaker $cb;

    protected function setUp(): void
    {
        parent::setUp();

        $metrics = $this->createMock(Metrics::class);
        $this->cb = new CircuitBreaker($metrics);
    }

    public function test_closed_state_allows_all_requests(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', true);

        $this->assertTrue($this->cb->isAvailable('get.user'));
        $this->assertTrue($this->cb->isAvailable('get.user'));
    }

    public function test_disabled_circuit_breaker_always_allows(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', false);

        // Threshold ga yetgandan keyin ham o'tadi
        foreach (range(1, 10) as $i) {
            $this->cb->recordFailure('get.user');
        }

        $this->assertTrue($this->cb->isAvailable('get.user'));
    }

    public function test_opens_after_reaching_failure_threshold(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', true);
        config()->set('micro-rabbitmq.circuit_breaker.threshold', 3);
        config()->set('micro-rabbitmq.circuit_breaker.timeout_seconds', 30);

        $this->cb->recordFailure('get.balance');
        $this->assertTrue($this->cb->isAvailable('get.balance'), 'Threshold ga yetmagan — ruxsat berilishi kerak');

        $this->cb->recordFailure('get.balance');
        $this->assertTrue($this->cb->isAvailable('get.balance'), 'Threshold ga yetmagan — ruxsat berilishi kerak');

        $this->cb->recordFailure('get.balance');
        $this->assertFalse($this->cb->isAvailable('get.balance'), 'Threshold ga yetdi — bloklanishi kerak');
    }

    public function test_success_resets_circuit_back_to_closed(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', true);
        config()->set('micro-rabbitmq.circuit_breaker.threshold', 2);
        config()->set('micro-rabbitmq.circuit_breaker.timeout_seconds', 1);

        $this->cb->recordFailure('notify.send');
        $this->cb->recordFailure('notify.send');

        $this->assertFalse($this->cb->isAvailable('notify.send'), 'OPEN bo\'lishi kerak');

        // Vaqt o\'tdi — half-open ga o\'tadi
        \Illuminate\Support\Facades\Cache::put(
            'micro_rabbit_cb_opened_at_'.md5('notify.send'),
            time() - 2,
            now()->addMinutes(5)
        );
        \Illuminate\Support\Facades\Cache::put(
            'micro_rabbit_cb_state_'.md5('notify.send'),
            'open',
            now()->addMinutes(5)
        );

        $this->assertTrue($this->cb->isAvailable('notify.send'), 'Timeout o\'tdi — half-open: ruxsat berilishi kerak');

        $this->cb->recordSuccess('notify.send');
        $this->assertTrue($this->cb->isAvailable('notify.send'), 'Muvaffaqiyatdan keyin CLOSED — ruxsat berilishi kerak');
    }

    public function test_failure_count_tracked_correctly(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', true);
        config()->set('micro-rabbitmq.circuit_breaker.threshold', 10);
        config()->set('micro-rabbitmq.circuit_breaker.timeout_seconds', 30);

        $this->assertSame(0, $this->cb->getFailureCount('order.create'));

        $this->cb->recordFailure('order.create');
        $this->cb->recordFailure('order.create');
        $this->cb->recordFailure('order.create');

        $this->assertSame(3, $this->cb->getFailureCount('order.create'));
    }

    public function test_different_routing_keys_have_independent_state(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', true);
        config()->set('micro-rabbitmq.circuit_breaker.threshold', 2);
        config()->set('micro-rabbitmq.circuit_breaker.timeout_seconds', 30);

        $this->cb->recordFailure('user.get');
        $this->cb->recordFailure('user.get');

        $this->assertFalse($this->cb->isAvailable('user.get'), 'user.get bloklanishi kerak');
        $this->assertTrue($this->cb->isAvailable('order.get'), 'order.get mustaqil — ruxsat berilishi kerak');
    }
}
