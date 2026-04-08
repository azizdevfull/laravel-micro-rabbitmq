<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Facades\MicroRabbit;
use Azizdev\MicroRabbit\Testing\MicroRabbitFake;
use Azizdev\MicroRabbit\Tests\TestCase;

class MicroRabbitFacadeFakeTest extends TestCase
{
    public function test_fake_replaces_facade_and_records_publishes(): void
    {
        $fake = MicroRabbit::fake();

        $this->assertInstanceOf(MicroRabbitFake::class, $fake);

        MicroRabbit::publish('orders.created', ['id' => 10]);
        $fake->assertPublished('orders.created', fn (array $payload) => ($payload['id'] ?? null) === 10);
    }

    public function test_fake_request_returns_stub_response_and_is_recorded(): void
    {
        $fake = MicroRabbit::fake();

        $response = MicroRabbit::request('payments.verify', ['invoice_id' => 77], 2);

        $this->assertSame(['status' => 'fake_response', 'is_test' => true], $response);
        $fake->assertPublished('payments.verify', fn (array $payload) => ($payload['invoice_id'] ?? null) === 77);
    }

    public function test_fake_flush_clears_recorded_messages(): void
    {
        $fake = MicroRabbit::fake();
        MicroRabbit::publish('event.a', ['x' => 1]);

        $fake->flush();
        $fake->assertNotPublished('event.a');
    }
}

