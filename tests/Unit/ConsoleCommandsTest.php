<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\Consumer;
use Azizdev\MicroRabbit\Services\Retrier;
use Azizdev\MicroRabbit\Tests\TestCase;

class ConsoleCommandsTest extends TestCase
{
    public function test_consume_command_passes_selected_queue_to_consumer(): void
    {
        $consumer = $this->createMock(Consumer::class);
        $consumer->expects($this->once())->method('consume')->with('bench_main');
        $this->app->instance(Consumer::class, $consumer);

        $this->artisan('micro:consume', ['--queue' => 'bench_main'])
            ->expectsOutputToContain('RabbitMQ Worker ishga tushmoqda')
            ->assertSuccessful();
    }

    public function test_retry_command_restores_messages_from_failed_queue(): void
    {
        $retrier = $this->createMock(Retrier::class);
        $retrier->expects($this->once())->method('retry')->with('bench_main')->willReturn(3);
        $this->app->instance(Retrier::class, $retrier);

        $this->artisan('micro:retry', ['queue' => 'bench_main'])
            ->expectsOutputToContain('Kutilmoqda... Navbat: bench_main_failed')
            ->expectsOutputToContain('3 ta xabar muvaffaqiyatli asosiy navbatga')
            ->assertSuccessful();
    }

    public function test_retry_command_reports_when_failed_queue_is_empty(): void
    {
        $retrier = $this->createMock(Retrier::class);
        $retrier->expects($this->once())->method('retry')->with('bench_main')->willReturn(0);
        $this->app->instance(Retrier::class, $retrier);

        $this->artisan('micro:retry', ['queue' => 'bench_main'])
            ->expectsOutputToContain("xato xabarlar yo'q")
            ->assertSuccessful();
    }
}

