<?php

namespace Azizdev\MicroRabbit\Tests\Fixtures;

use RuntimeException;

class FailingHandler
{
    public function handle(array $data): void
    {
        throw new RuntimeException('forced failure');
    }
}

