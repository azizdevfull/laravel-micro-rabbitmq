<?php

namespace Azizdev\MicroRabbit\Console\Commands;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Illuminate\Console\Command;
use Illuminate\Database\Eloquent\Builder;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Message\AMQPMessage;

class OutboxWorkCommand extends Command
{
    protected $signature = 'micro:outbox:work';

    protected $description = 'Outbox jadvalida yigilgan xatlarni RabbitMQ ga otish (Relay)';

    protected bool $isRunning = true;

    /** @var array<int, true> */
    private array $confirmReadyChannels = [];

    private int $lastHealthReportAt = 0;

    public function handle(RabbitMQConnection $connection, Metrics $metrics)
    {
        $this->info(' [*] MicroRabbit Outbox Relay ishga tushdi. Chiqish uchun CTRL+C bosing.');

        $maxAttempts = config('micro-rabbitmq.features.outbox.max_attempts', 3);
        $publishTimeout = (float) config('micro-rabbitmq.features.outbox.publish_timeout_seconds', 5.0);
        $batchSize = max(1, (int) config('micro-rabbitmq.features.outbox.batch_size', 20));
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');
        $healthIntervalSeconds = max(1, (int) config('micro-rabbitmq.monitoring.outbox_health_interval_seconds', 10));
        $backlogAlertThreshold = max(1, (int) config('micro-rabbitmq.monitoring.alert_outbox_backlog_threshold', 1000));
        $blockedAlertThreshold = max(1, (int) config('micro-rabbitmq.monitoring.alert_outbox_blocked_threshold', 100));

        if (extension_loaded('pcntl')) {
            pcntl_async_signals(true);
            $shutdownHandler = function (): void {
                $this->isRunning = false;
            };
            pcntl_signal(SIGINT, $shutdownHandler);
            pcntl_signal(SIGTERM, $shutdownHandler);
        }

        while ($this->isRunning) {
            try {
                $channel = $connection->connect();
            } catch (\Exception $e) {
                if (! $this->isRunning) {
                    break;
                }

                // Agar RabbitMQ umuman yonmagan bo'lsa, worker qulamasdan kutaveradi
                $this->error("RabbitMQ ga ulanib bo'lmayapti. Qayta urinilmoqda... ");
                $metrics->increment('outbox_connection_error');
                sleep(3);

                continue;
            }

            while ($this->isRunning) {
                $this->reportOutboxHealth($metrics, $maxAttempts, $healthIntervalSeconds, $backlogAlertThreshold, $blockedAlertThreshold);
                $results = $this->relayBatch($channel, $maxAttempts, $publishTimeout, $exchangeType, $batchSize);

                if ($results === []) {
                    sleep(1);
                    break;
                }

                foreach ($results as $result) {
                    if ($result['status'] === 'sent') {
                        $this->line("[\033[32mYUBORILDI\033[0m] {$result['routing_key']} (ID: {$result['message_id']})");
                        $metrics->increment('outbox_sent', 1, ['routing_key' => $result['routing_key']]);
                        continue;
                    }

                    if ($result['status'] === 'blocked') {
                        $this->error("[\033[31mBLOKLANDI\033[0m] {$result['routing_key']} xati limitdan ({$maxAttempts}) oshdi. Bazada qoldirildi.");
                        $metrics->increment('outbox_blocked_message', 1, ['routing_key' => $result['routing_key']]);
                        continue;
                    }

                    $metrics->increment('outbox_retryable_error', 1, ['routing_key' => $result['routing_key']]);
                    $this->warn("[\033[33mXATOLIK\033[0m] RabbitMQ uzildi! Urinish: {$result['attempts']}/{$maxAttempts}");
                    $connection->close();
                    $this->confirmReadyChannels = [];
                    sleep(3);
                    continue 2;
                }
            }
        }

        $connection->close();
        $this->confirmReadyChannels = [];

        return self::SUCCESS;
    }

    /**
     * Xabarlar batch'ini transaction+lock bilan xavfsiz relay qiladi.
     * SKIP LOCKED orqali parallel workerlar bir-biriga kamroq xalaqit beradi.
     */
    private function relayBatch(AMQPChannel $channel, int $maxAttempts, float $publishTimeout, string $exchangeType, int $batchSize): array
    {
        return DB::transaction(function () use ($channel, $maxAttempts, $publishTimeout, $exchangeType, $batchSize) {
            $query = MicroOutbox::where('attempts', '<', $maxAttempts)->orderBy('id', 'asc');
            $this->applyQueueLock($query);

            /** @var \Illuminate\Database\Eloquent\Collection<int, MicroOutbox> $messages */
            $messages = $query->limit($batchSize)->get();

            if ($messages->isEmpty()) {
                return [];
            }

            $results = [];
            foreach ($messages as $msg) {
                try {
                    $this->ensureConfirmMode($channel);
                    $channel->exchange_declare($msg->exchange, $exchangeType, false, true, false);

                    $amqpMessage = new AMQPMessage(json_encode($msg->payload), [
                        'content_type' => 'application/json',
                        'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                    ]);

                    $publishError = null;

                    $channel->set_nack_handler(function (AMQPMessage $nackedMessage) use (&$publishError): void {
                        $publishError = 'Broker NACK qaytardi';
                    });

                    $channel->set_return_listener(function (int $replyCode, string $replyText, string $exchange, string $routingKey, AMQPMessage $returnedMessage) use (&$publishError): void {
                        $publishError = "Broker return qildi: code={$replyCode}, text={$replyText}, exchange={$exchange}, routing_key={$routingKey}";
                    });

                    $channel->basic_publish($amqpMessage, $msg->exchange, $msg->routing_key, true);
                    $channel->wait_for_pending_acks_returns($publishTimeout);

                    if ($publishError !== null) {
                        throw new \RuntimeException($publishError);
                    }

                    $messageId = $msg->payload['id'] ?? 'unknown';
                    $routingKey = $msg->routing_key;
                    $msg->delete();

                    $results[] = [
                        'status' => 'sent',
                        'routing_key' => $routingKey,
                        'message_id' => $messageId,
                    ];
                } catch (\Throwable $e) {
                    $msg->attempts = $msg->attempts + 1;
                    $msg->error_message = $e->getMessage();
                    $msg->save();

                    $results[] = [
                        'status' => $msg->attempts >= $maxAttempts ? 'blocked' : 'retryable_error',
                        'routing_key' => $msg->routing_key,
                        'attempts' => $msg->attempts,
                    ];

                    break;
                }
            }

            return $results;
        }, 3);
    }

    private function applyQueueLock(Builder $query): void
    {
        $driver = DB::getDriverName();
        if (in_array($driver, ['mysql', 'pgsql'], true)) {
            $query->lock('FOR UPDATE SKIP LOCKED');
            return;
        }

        $query->lockForUpdate();
    }

    private function reportOutboxHealth(
        Metrics $metrics,
        int $maxAttempts,
        int $healthIntervalSeconds,
        int $backlogAlertThreshold,
        int $blockedAlertThreshold
    ): void {
        $now = time();
        if (($now - $this->lastHealthReportAt) < $healthIntervalSeconds) {
            return;
        }
        $this->lastHealthReportAt = $now;

        $backlog = MicroOutbox::where('attempts', '<', $maxAttempts)->count();
        $blocked = MicroOutbox::where('attempts', '>=', $maxAttempts)->count();

        $metrics->gauge('outbox_backlog', $backlog);
        $metrics->gauge('outbox_blocked', $blocked);

        if ($backlog >= $backlogAlertThreshold) {
            $message = "MicroRabbit alert: outbox backlog yuqori ({$backlog} >= {$backlogAlertThreshold})";
            Log::warning($message);
            $this->warn(" [!] {$message}");
            $metrics->increment('alert_outbox_backlog');
        }

        if ($blocked >= $blockedAlertThreshold) {
            $message = "MicroRabbit alert: outbox blocked xabarlar yuqori ({$blocked} >= {$blockedAlertThreshold})";
            Log::warning($message);
            $this->warn(" [!] {$message}");
            $metrics->increment('alert_outbox_blocked');
        }
    }

    private function ensureConfirmMode(AMQPChannel $channel): void
    {
        $channelId = spl_object_id($channel);
        if (isset($this->confirmReadyChannels[$channelId])) {
            return;
        }

        $channel->confirm_select();
        $this->confirmReadyChannels[$channelId] = true;
    }
}
