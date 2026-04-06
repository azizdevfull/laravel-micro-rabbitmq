<?php

namespace Azizdev\MicroRabbit\Console;

use Illuminate\Console\Command;
use Azizdev\MicroRabbit\Services\Retrier;

class RetryCommand extends Command
{
    protected $signature = 'micro:retry {queue? : Qaysi navbatdagi xatolarni qaytarish kerak}';
    protected $description = 'Dead Letter Exchange (qabriston) dagi xatlarni qayta ishlash uchun asosiy navbatga qaytarish';

    public function handle(Retrier $retrier): int
    {
        $targetQueue = $this->argument('queue') ?? env('MICRO_RABBITMQ_QUEUE', config('app.name') . '_queue');
        $failedQueue = $targetQueue . '_failed';

        $this->info("Kutilmoqda... Navbat: {$failedQueue}");

        try {
            // Butun logika Service qatlamiga topshirildi!
            $restoredCount = $retrier->retry($targetQueue);

            if ($restoredCount === 0) {
                $this->warn(" [✓] '{$failedQueue}' navbatida xato xabarlar yo'q.");
            } else {
                $this->info(" [\033[32m✓\033[0m] {$restoredCount} ta xabar muvaffaqiyatli asosiy navbatga ({$targetQueue}) qaytarildi!");
            }

        } catch (\Exception $e) {
            $this->error("Xatolik: " . $e->getMessage());
            return self::FAILURE;
        }

        return self::SUCCESS;
    }
}