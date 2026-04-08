<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Tests\TestCase;
use Illuminate\Support\Facades\File;

class CacheEventsCommandTest extends TestCase
{
    public function test_command_scans_paths_and_writes_optimized_event_cache(): void
    {
        config()->set('micro-rabbitmq.paths', [
            realpath(__DIR__.'/../Fixtures/Scan'),
        ]);
        config()->set('micro-rabbitmq.retry.max_attempts', 3);
        config()->set('micro-rabbitmq.retry.delay_ms', 10000);
        config()->set('micro-rabbitmq.retry.enabled', true);

        $this->artisan('micro:cache')
            ->expectsOutputToContain('Eventlar muvaffaqiyatli keshlandi!')
            ->assertSuccessful();

        $this->assertTrue(File::exists($this->eventsCachePath()));
        $events = require $this->eventsCachePath();

        $byRouting = [];
        foreach ($events as $event) {
            $byRouting[$event['routing_key']] = $event;
        }

        $this->assertArrayHasKey('scan.configured', $byRouting);
        $this->assertArrayHasKey('scan.properties', $byRouting);
        $this->assertArrayNotHasKey('no.attribute', $byRouting);

        $configured = $byRouting['scan.configured'];
        $this->assertSame('scan_exchange', $configured['exchange']);
        $this->assertSame('scan_queue', $configured['queue']);
        $this->assertSame(7, $configured['config']['maxRetries']);
        $this->assertSame(2222, $configured['config']['retryDelay']);
        $this->assertFalse($configured['config']['isRetryEnabled']);
        $this->assertTrue($configured['config']['hasRules']);

        $propertyBased = $byRouting['scan.properties'];
        $this->assertSame(9, $propertyBased['config']['maxRetries']);
        $this->assertSame(10000, $propertyBased['config']['retryDelay']);
        $this->assertFalse($propertyBased['config']['isRetryEnabled']);
        $this->assertFalse($propertyBased['config']['hasRules']);
    }

    public function test_command_skips_missing_path_without_failing(): void
    {
        config()->set('micro-rabbitmq.paths', [
            '/definitely/missing/path',
            realpath(__DIR__.'/../Fixtures/Scan'),
        ]);

        $this->artisan('micro:cache')
            ->expectsOutputToContain("Skaner o'tkazib yuborildi")
            ->assertSuccessful();
    }
}

