<?php

namespace Azizdev\MicroRabbit\Console;

use Illuminate\Console\Command;
use Azizdev\MicroRabbit\Services\Consumer;

class ConsumeCommand extends Command
{
    protected $signature = 'micro:consume';
    protected $description = 'RabbitMQ dan mikroservis eventlarini o\'qishni boshlash (Worker)';

    public function handle(Consumer $consumer): int
    {
        $this->info('RabbitMQ Worker ishga tushmoqda...');

        try {
            $consumer->consume();
        } catch (\Throwable $e) {
            $this->error('Xatolik yuz berdi: ' . $e->getMessage());
            return self::FAILURE;
        }

        return self::SUCCESS;
    }
}