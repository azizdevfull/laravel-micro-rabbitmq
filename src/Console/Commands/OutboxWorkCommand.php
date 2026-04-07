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

    public function handle(RabbitMQConnection $connection)
    {
        $this->info(' [*] MicroRabbit Outbox Relay ishga tushdi. Chiqish uchun CTRL+C bosing.');

        $maxAttempts = config('micro-rabbitmq.features.outbox.max_attempts', 3);

        while (true) {
            try {
                $channel = $connection->connect();
            } catch (\Exception $e) {
                // Agar RabbitMQ umuman yonmagan bo'lsa, worker qulamasdan kutaveradi
                $this->error("RabbitMQ ga ulanib bo'lmayapti. Qayta urinilmoqda... ");
                sleep(3);

                continue;
            }

            while (true) {
                $result = $this->relayNextMessage($channel, $maxAttempts);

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
                sleep(3);
                break;
            }
        }
    }

    /**
     * Bir dona xabarni transaction+lock orqali xavfsiz relay qiladi.
     * Shu yo'l bilan bir nechta worker parallel ishlaganda dublikat publish kamayadi.
     */
    private function relayNextMessage(AMQPChannel $channel, int $maxAttempts): array
    {
        return DB::transaction(function () use ($channel, $maxAttempts) {
            /** @var MicroOutbox|null $msg */
            $msg = MicroOutbox::where('attempts', '<', $maxAttempts)
                ->orderBy('id', 'asc')
                ->lockForUpdate()
                ->first();

            if (! $msg) {
                return ['status' => 'empty'];
            }

            try {
                $channel->exchange_declare($msg->exchange, 'topic', false, true, false);

                $amqpMessage = new AMQPMessage(json_encode($msg->payload), [
                    'content_type' => 'application/json',
                    'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                ]);

                $channel->basic_publish($amqpMessage, $msg->exchange, $msg->routing_key);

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
}
