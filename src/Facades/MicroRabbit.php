<?php

namespace Azizdev\MicroRabbit\Facades;

use Azizdev\MicroRabbit\Services\Publisher;
use Azizdev\MicroRabbit\Testing\MicroRabbitFake;
use Illuminate\Support\Facades\Facade;

/**
 * @method static void publish(string $routingKey, array $payload)
 * @method static void flushPendingConfirms()
 *
 * @see Publisher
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

    /**
     * RabbitMQ o'rniga soxta (Fake) obyektni almashtirish
     * Bu faqat test muhitida (Pest / PHPUnit) ishlaydi!
     */
    public static function fake()
    {
        $fake = new MicroRabbitFake;

        // Laravel'ning asosiy konteynerida yozuvni almashtiramiz
        static::swap($fake);

        return $fake;
    }
}
