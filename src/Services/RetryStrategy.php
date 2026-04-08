<?php

namespace Azizdev\MicroRabbit\Services;

use Azizdev\MicroRabbit\Exceptions\DoNotRetryException;
use Throwable;

class RetryStrategy
{
    /**
     * @param  array<string, mixed>  $handlerConfig
     */
    public function shouldRetry(Throwable $exception, array $handlerConfig, int $retryCount): bool
    {
        if (! ($handlerConfig['isRetryEnabled'] ?? true)) {
            return false;
        }

        $maxRetries = max(0, (int) ($handlerConfig['maxRetries'] ?? 0));
        if ($retryCount >= $maxRetries) {
            return false;
        }

        return ! $this->isNonRetryable($exception);
    }

    /**
     * @param  array<string, mixed>  $handlerConfig
     */
    public function noRetryReason(Throwable $exception, array $handlerConfig, int $retryCount): string
    {
        if (! ($handlerConfig['isRetryEnabled'] ?? true)) {
            return "Retry o'chirilgan";
        }

        $maxRetries = max(0, (int) ($handlerConfig['maxRetries'] ?? 0));
        if ($retryCount >= $maxRetries) {
            return 'Limit tugadi';
        }

        if ($this->isNonRetryable($exception)) {
            return 'Qayta urinilmaydigan xatolik: '.$exception::class;
        }

        return "Retry o'chirilgan";
    }

    public function nextDelayMs(int $retryCount, int $baseDelayMs): int
    {
        $base = max(1, $baseDelayMs);
        $multiplier = max(1.0, (float) config('micro-rabbitmq.retry.backoff_multiplier', 2.0));
        $maxDelay = max($base, (int) config('micro-rabbitmq.retry.max_delay_ms', 300000));
        $jitter = max(0, (int) config('micro-rabbitmq.retry.jitter_ms', 250));

        $delay = (float) $base;
        for ($i = 0; $i < max(0, $retryCount); $i++) {
            $delay *= $multiplier;
            if ($delay >= $maxDelay) {
                $delay = (float) $maxDelay;
                break;
            }
        }

        $delay = min($maxDelay, max(1, (int) round($delay)));

        if ($jitter > 0) {
            $delay = min($maxDelay, $delay + random_int(0, $jitter));
        }

        return $delay;
    }

    private function isNonRetryable(Throwable $exception): bool
    {
        if ($exception instanceof DoNotRetryException) {
            return true;
        }

        $nonRetryable = config('micro-rabbitmq.retry.non_retryable_exceptions', []);
        if (! is_array($nonRetryable)) {
            return false;
        }

        foreach ($nonRetryable as $className) {
            if (! is_string($className) || $className === '') {
                continue;
            }

            if (is_a($exception, $className)) {
                return true;
            }
        }

        return false;
    }
}
