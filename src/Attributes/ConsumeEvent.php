<?php

namespace Azizdev\MicroRabbit\Attributes;

use Attribute;

#[Attribute(Attribute::TARGET_CLASS)]
class ConsumeEvent
{
    public function __construct(
        public string $routingKey,
        public ?string $exchange = null,
        public ?string $queue = null
    ) {
    }
}