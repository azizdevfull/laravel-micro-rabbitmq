<?php

namespace Azizdev\MicroRabbit\Services;

use Illuminate\Support\Facades\Cache;

/**
 * Redis-based Circuit Breaker for RPC calls.
 *
 * States:
 *  CLOSED    — normal, all requests pass through
 *  OPEN      — tripped, all requests are rejected immediately
 *  HALF_OPEN — one probe request is allowed to test recovery
 */
class CircuitBreaker
{
    private const STATE_CLOSED = 'closed';

    private const STATE_OPEN = 'open';

    private const STATE_HALF_OPEN = 'half_open';

    public function __construct(protected Metrics $metrics) {}

    /**
     * Should the request be allowed through?
     */
    public function isAvailable(string $routingKey): bool
    {
        if (! config('micro-rabbitmq.circuit_breaker.enabled', true)) {
            return true;
        }

        $state = $this->getState($routingKey);

        if ($state === self::STATE_CLOSED) {
            return true;
        }

        if ($state === self::STATE_OPEN) {
            $openedAt = Cache::get($this->openedAtKey($routingKey));
            $timeout = (int) config('micro-rabbitmq.circuit_breaker.timeout_seconds', 30);

            if ($openedAt !== null && time() - $openedAt >= $timeout) {
                // Grace period o'tdi — bitta probe request o'tkazamiz
                Cache::put(
                    $this->stateKey($routingKey),
                    self::STATE_HALF_OPEN,
                    now()->addSeconds($timeout + 60)
                );

                return true;
            }

            return false;
        }

        // HALF_OPEN: probe request o'tmoqda
        return true;
    }

    /**
     * RPC muvaffaqiyatli bo'ldi — circuit ni yopamiz (CLOSED).
     */
    public function recordSuccess(string $routingKey): void
    {
        $state = $this->getState($routingKey);

        if ($state !== self::STATE_CLOSED) {
            Cache::forget($this->stateKey($routingKey));
            Cache::forget($this->failureKey($routingKey));
            Cache::forget($this->openedAtKey($routingKey));

            $this->metrics->increment('circuit_breaker_closed', 1, ['routing_key' => $routingKey]);
        }
    }

    /**
     * RPC xato berdi — counter oshiramiz, kerak bo'lsa OPEN qilamiz.
     */
    public function recordFailure(string $routingKey): void
    {
        $threshold = (int) config('micro-rabbitmq.circuit_breaker.threshold', 5);
        $timeout = (int) config('micro-rabbitmq.circuit_breaker.timeout_seconds', 30);

        // Failure counter ni oshiramiz (TTL = timeout * 2 — eskirgan xatolar hisobga olinmaydi)
        $failures = (int) Cache::get($this->failureKey($routingKey), 0) + 1;
        Cache::put($this->failureKey($routingKey), $failures, now()->addSeconds($timeout * 2));

        if ($failures >= $threshold) {
            Cache::put(
                $this->stateKey($routingKey),
                self::STATE_OPEN,
                now()->addSeconds($timeout + 60)
            );
            Cache::put($this->openedAtKey($routingKey), time(), now()->addSeconds($timeout + 60));

            $this->metrics->increment('circuit_breaker_opened', 1, ['routing_key' => $routingKey]);
        }
    }

    public function getState(string $routingKey): string
    {
        return Cache::get($this->stateKey($routingKey), self::STATE_CLOSED);
    }

    public function getFailureCount(string $routingKey): int
    {
        return (int) Cache::get($this->failureKey($routingKey), 0);
    }

    private function stateKey(string $routingKey): string
    {
        return 'micro_rabbit_cb_state_'.md5($routingKey);
    }

    private function failureKey(string $routingKey): string
    {
        return 'micro_rabbit_cb_failures_'.md5($routingKey);
    }

    private function openedAtKey(string $routingKey): string
    {
        return 'micro_rabbit_cb_opened_at_'.md5($routingKey);
    }
}
