<?php

namespace Azizdev\MicroRabbit\Services;

use Azizdev\MicroRabbit\Events\MetricRecorded;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\Event;

class Metrics
{
    /**
     * @param  array<string, scalar>  $tags
     */
    public function increment(string $metric, int $by = 1, array $tags = []): int|float
    {
        if (! $this->isEnabled()) {
            return 0;
        }

        $key = $this->cacheKey($metric, $tags);
        $ttl = $this->ttlSeconds();

        if (! Cache::has($key)) {
            Cache::put($key, 0, now()->addSeconds($ttl));
        }

        $value = Cache::increment($key, $by);
        Cache::put($key, $value, now()->addSeconds($ttl));

        Event::dispatch(new MetricRecorded($metric, $value, $tags));

        return $value;
    }

    /**
     * @param  array<string, scalar>  $tags
     */
    public function gauge(string $metric, int|float $value, array $tags = []): int|float
    {
        if (! $this->isEnabled()) {
            return 0;
        }

        Cache::put($this->cacheKey($metric, $tags), $value, now()->addSeconds($this->ttlSeconds()));
        Event::dispatch(new MetricRecorded($metric, $value, $tags));

        return $value;
    }

    /**
     * @param  array<string, scalar>  $tags
     */
    public function get(string $metric, array $tags = [], int|float $default = 0): int|float
    {
        if (! $this->isEnabled()) {
            return $default;
        }

        $value = Cache::get($this->cacheKey($metric, $tags), $default);

        return is_numeric($value) ? $value + 0 : $default;
    }

    /**
     * @param  array<string, scalar>  $tags
     */
    private function cacheKey(string $metric, array $tags): string
    {
        ksort($tags);

        $tagString = '';
        foreach ($tags as $tagKey => $tagValue) {
            $tagString .= '|'.$tagKey.':'.$tagValue;
        }

        return config('micro-rabbitmq.monitoring.cache_prefix', 'micro_rabbit_metrics').':'.$metric.$tagString;
    }

    private function isEnabled(): bool
    {
        return (bool) config('micro-rabbitmq.monitoring.enabled', true);
    }

    private function ttlSeconds(): int
    {
        return max(60, (int) config('micro-rabbitmq.monitoring.cache_ttl_seconds', 86400));
    }
}

