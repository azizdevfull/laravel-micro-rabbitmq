<?php

namespace Azizdev\MicroRabbit\Tests\Fixtures\Scan;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;

#[ConsumeEvent('scan.properties', 'scan_exchange', 'scan_queue')]
class PropertyConfiguredConsumer
{
    public int $tries = 9;

    public bool $enableRetry = false;

    public function handle(array $data): void
    {
    }
}

