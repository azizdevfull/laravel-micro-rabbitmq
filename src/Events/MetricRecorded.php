<?php

namespace Azizdev\MicroRabbit\Events;

class MetricRecorded
{
    /**
     * @param  array<string, scalar>  $tags
     */
    public function __construct(
        public string $metric,
        public int|float $value,
        public array $tags = []
    ) {}
}

