<?php

namespace Azizdev\MicroRabbit\Console;

use Illuminate\Console\Command;
use Azizdev\MicroRabbit\Services\Consumer;

class ConsumeCommand extends Command
{
    // Komandaga opsiya qo'shildi
    protected $signature = 'micro:consume {--queue= : Maxsus navbat nomi}';
    protected $description = 'RabbitMQ dan mikroservis eventlarini o\'qishni boshlash';

    public function handle(Consumer $consumer): int
    {
        $targetQueue = $this->option('queue');

        $this->info("RabbitMQ Worker ishga tushmoqda..." . ($targetQueue ? " [Navbat: {$targetQueue}]" : " [Barcha navbatlar]"));

        try {
            $consumer->consume($targetQueue);
        } catch (\Throwable $e) {
            $this->error('Xatolik yuz berdi: ' . $e->getMessage());
            return self::FAILURE;
        }

        return self::SUCCESS;
    }
}