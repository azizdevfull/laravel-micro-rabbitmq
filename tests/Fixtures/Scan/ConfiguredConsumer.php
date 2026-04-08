<?php

namespace Azizdev\MicroRabbit\Tests\Fixtures\Scan;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Azizdev\MicroRabbit\Attributes\MicroConfig;

#[ConsumeEvent('scan.configured', 'scan_exchange', 'scan_queue')]
#[MicroConfig(tries: 7, delayMs: 2222, retry: false)]
class ConfiguredConsumer
{
    public int $tries = 3;

    public bool $enableRetry = true;

    public function rules(): array
    {
        return [
            'id' => 'required|integer',
        ];
    }

    public function handle(array $data): void
    {
    }
}

