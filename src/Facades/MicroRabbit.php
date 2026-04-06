<?php

namespace Azizdev\MicroRabbit\Facades;

use Illuminate\Support\Facades\Facade;

/**
 * @method static void publish(string $routingKey, array $payload)
 * @see \Azizdev\MicroRabbit\Services\Publisher
 */
class MicroRabbit extends Facade
{
    /**
     * Get the registered name of the component.
     */
    protected static function getFacadeAccessor(): string
    {
        return 'micro-rabbit';
    }
}