<?php

namespace Azizdev\MicroRabbit\Attributes;

use Attribute;

#[Attribute(Attribute::TARGET_CLASS)]
class MicroConfig
{
    public function __construct(
        public ?int $tries = null,
        public ?int $delayMs = null,
        public ?bool $retry = null
    ) {
    }
}