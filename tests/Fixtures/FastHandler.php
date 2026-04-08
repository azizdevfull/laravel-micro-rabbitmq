<?php

namespace Azizdev\MicroRabbit\Tests\Fixtures;

class FastHandler
{
    /** @var array<int, array<string, mixed>> */
    public static array $received = [];

    public function handle(array $data): array
    {
        self::$received[] = $data;

        return ['ok' => true, 'echo' => $data];
    }
}

