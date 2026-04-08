<?php

namespace Azizdev\MicroRabbit\Console\Commands;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Message\AMQPMessage;

class OutboxWorkCommand extends Command
{
    protected $signature = 'micro:outbox:work';

    protected $description = 'Outbox jadvalida yigilgan xatlarni RabbitMQ ga otish (Relay)';

    protected bool $isRunning = true;

    /** @var array<int, true> */
    private array $confirmReadyChannels = [];

    public function handle(RabbitMQConnection $connection)
    {
        $this->info(' [*] MicroRabbit Outbox Relay ishga tushdi. Chiqish uchun CTRL+C bosing.');

        $maxAttempts = config('micro-rabbitmq.features.outbox.max_attempts', 3);
        $publishTimeout = (float) config('micro-rabbitmq.features.outbox.publish_timeout_seconds', 5.0);
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');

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
                sleep(3);

                continue;
            }

            while ($this->isRunning) {
                $result = $this->relayNextMessage($channel, $maxAttempts, $publishTimeout, $exchangeType);

                if ($result['status'] === 'empty') {
                    sleep(1);
                    break;
                }

                if ($result['status'] === 'sent') {
                    $this->line("[\033[32mYUBORILDI\033[0m] {$result['routing_key']} (ID: {$result['message_id']})");

                    continue;
                }

                if ($result['status'] === 'blocked') {
                    $this->error("[\033[31mBLOKLANDI\033[0m] {$result['routing_key']} xati limitdan ({$maxAttempts}) oshdi. Bazada qoldirildi.");

                    continue;
                }

                $this->warn("[\033[33mXATOLIK\033[0m] RabbitMQ uzildi! Urinish: {$result['attempts']}/{$maxAttempts}");
                $connection->close();
                $this->confirmReadyChannels = [];
                sleep(3);
                break;
            }
        }

        $connection->close();
        $this->confirmReadyChannels = [];

        return self::SUCCESS;
    }

    /**
     * Bir dona xabarni transaction+lock orqali xavfsiz relay qiladi.
     * Shu yo'l bilan bir nechta worker parallel ishlaganda dublikat publish kamayadi.
     */
    private function relayNextMessage(AMQPChannel $channel, int $maxAttempts, float $publishTimeout, string $exchangeType): array
    {
        return DB::transaction(function () use ($channel, $maxAttempts, $publishTimeout, $exchangeType) {
            /** @var MicroOutbox|null $msg */
            $msg = MicroOutbox::where('attempts', '<', $maxAttempts)
                ->orderBy('id', 'asc')
                ->lockForUpdate()
                ->first();

            if (! $msg) {
                return ['status' => 'empty'];
            }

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

                return [
                    'status' => 'sent',
                    'routing_key' => $routingKey,
                    'message_id' => $messageId,
                ];
            } catch (\Throwable $e) {
                $msg->attempts = $msg->attempts + 1;
                $msg->error_message = $e->getMessage();
                $msg->save();

                return [
                    'status' => $msg->attempts >= $maxAttempts ? 'blocked' : 'retryable_error',
                    'routing_key' => $msg->routing_key,
                    'attempts' => $msg->attempts,
                ];
            }
        }, 3);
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
