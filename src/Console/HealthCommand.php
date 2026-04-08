<?php

namespace Azizdev\MicroRabbit\Console;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\App;

class HealthCommand extends Command
{
    protected $signature = 'micro:health {--queue=* : Tekshiriladigan navbat(lar)}';

    protected $description = 'Outbox backlog, DLQ hajmi va publish timeout metrikalarini tekshiradi';

    public function handle(RabbitMQConnection $connection, Metrics $metrics): int
    {
        $maxAttempts = (int) config('micro-rabbitmq.features.outbox.max_attempts', 3);
        $backlogThreshold = (int) config('micro-rabbitmq.monitoring.alert_outbox_backlog_threshold', 1000);
        $blockedThreshold = (int) config('micro-rabbitmq.monitoring.alert_outbox_blocked_threshold', 100);
        $failedQueueThreshold = (int) config('micro-rabbitmq.monitoring.alert_failed_queue_threshold', 100);
        $publishTimeoutThreshold = (int) config('micro-rabbitmq.monitoring.alert_publish_timeout_count_threshold', 10);

        $outboxBacklog = MicroOutbox::where('attempts', '<', $maxAttempts)->count();
        $outboxBlocked = MicroOutbox::where('attempts', '>=', $maxAttempts)->count();

        $metrics->gauge('outbox_backlog', $outboxBacklog);
        $metrics->gauge('outbox_blocked', $outboxBlocked);

        $this->line("Outbox backlog: {$outboxBacklog}");
        $this->line("Outbox blocked: {$outboxBlocked}");

        if ($outboxBacklog >= $backlogThreshold) {
            $this->warn(" [!] ALERT: Outbox backlog limitdan oshdi ({$outboxBacklog} >= {$backlogThreshold})");
            $metrics->increment('alert_outbox_backlog');
        }
        if ($outboxBlocked >= $blockedThreshold) {
            $this->warn(" [!] ALERT: Outbox blocked limitdan oshdi ({$outboxBlocked} >= {$blockedThreshold})");
            $metrics->increment('alert_outbox_blocked');
        }

        $queues = $this->resolveQueues();
        if ($queues === []) {
            $this->warn("DLQ tekshiruvi uchun navbat topilmadi. Avval 'php artisan micro:cache' ishga tushiring.");
        } else {
            try {
                $channel = $connection->connect();
            } catch (\Throwable $e) {
                $this->error('RabbitMQ ga ulanib bo\'lmadi: '.$e->getMessage());

                return self::FAILURE;
            }

            $totalDlq = 0;
            foreach ($queues as $queue) {
                $failedQueue = $queue.'_failed';
                try {
                    [, $msgCount] = $channel->queue_declare($failedQueue, false, true, false, false);
                } catch (\Throwable $e) {
                    $this->warn("DLQ tekshirib bo'lmadi [{$failedQueue}]: ".$e->getMessage());
                    continue;
                }

                $totalDlq += (int) $msgCount;
                $this->line("DLQ {$failedQueue}: {$msgCount}");

                if ($msgCount >= $failedQueueThreshold) {
                    $this->warn(" [!] ALERT: {$failedQueue} limitdan oshdi ({$msgCount} >= {$failedQueueThreshold})");
                    $metrics->increment('alert_dlq_size', 1, ['queue' => $failedQueue]);
                }
            }

            $metrics->gauge('dlq_total_size', $totalDlq);
            $connection->close();
        }

        $publishTimeoutCount = (int) $metrics->get('publish_timeout');
        $this->line("Publish timeout count (TTL oynasi): {$publishTimeoutCount}");
        if ($publishTimeoutCount >= $publishTimeoutThreshold) {
            $this->warn(" [!] ALERT: Publish timeoutlar ko'paygan ({$publishTimeoutCount} >= {$publishTimeoutThreshold})");
            $metrics->increment('alert_publish_timeout');
        }

        return self::SUCCESS;
    }

    /**
     * @return array<int, string>
     */
    private function resolveQueues(): array
    {
        $requested = array_values(array_filter(array_map(static fn ($queue) => trim((string) $queue), (array) $this->option('queue'))));
        if ($requested !== []) {
            return array_values(array_unique($requested));
        }

        $cachePath = App::basePath('bootstrap/cache/micro-events.php');
        $events = file_exists($cachePath) ? require $cachePath : [];
        if (! is_array($events)) {
            return [];
        }

        $defaultQueue = env('MICRO_RABBITMQ_QUEUE', config('app.name').'_queue');
        $queues = [];
        foreach ($events as $event) {
            $queues[] = (string) ($event['queue'] ?? $defaultQueue);
        }

        $queues = array_values(array_filter(array_map('trim', $queues)));

        return array_values(array_unique($queues));
    }
}

