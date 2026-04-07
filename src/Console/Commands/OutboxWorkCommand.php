<?php

namespace Azizdev\MicroRabbit\Console\Commands;

use Illuminate\Console\Command;
use Azizdev\MicroRabbit\Models\MicroOutbox;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use PhpAmqpLib\Message\AMQPMessage;

class OutboxWorkCommand extends Command
{
    protected $signature = 'micro:outbox:work';
    protected $description = 'Outbox jadvalida yigilgan xatlarni RabbitMQ ga otish (Relay)';

    public function handle(RabbitMQConnection $connection)
    {
        $this->info(" [*] MicroRabbit Outbox Relay ishga tushdi. Chiqish uchun CTRL+C bosing.");

        $maxAttempts = config('micro-rabbitmq.features.outbox.max_attempts', 3);

        while (true) {
            try {
                // 1. 🔥 KANALNI HAR SAFAR TEKSHIRIB OLAMIZ! 
                // (Agar tirik bo'lsa millisoniyada o'zini qaytaradi, o'lik bo'lsa yangi ochadi)
                $channel = $connection->connect();
            } catch (\Exception $e) {
                // Agar RabbitMQ umuman yonmagan bo'lsa, worker qulamasdan kutaveradi
                $this->error("RabbitMQ ga ulanib bo'lmayapti. Qayta urinilmoqda... ");
                sleep(3);
                continue;
            }

            $messages = MicroOutbox::where('attempts', '<', $maxAttempts)
                ->orderBy('id', 'asc')
                ->limit(100)
                ->get();

            if ($messages->isEmpty()) {
                sleep(1);
                continue;
            }

            /** @var \Azizdev\MicroRabbit\Models\MicroOutbox $msg */
            foreach ($messages as $msg) {
                try {
                    $channel->exchange_declare($msg->exchange, 'topic', false, true, false);

                    $amqpMessage = new AMQPMessage(json_encode($msg->payload), [
                        'content_type' => 'application/json',
                        'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT
                    ]);

                    $channel->basic_publish($amqpMessage, $msg->exchange, $msg->routing_key);

                    $msg->delete();

                    $this->line("[\033[32mYUBORILDI\033[0m] {$msg->routing_key} (ID: {$msg->payload['id']})");

                } catch (\Exception $e) {
                    $msg->increment('attempts');
                    $msg->update(['error_message' => $e->getMessage()]);

                    $currentAttempt = $msg->attempts;

                    if ($currentAttempt >= $maxAttempts) {
                        $this->error("[\033[31mBLOKLANDI\033[0m] {$msg->routing_key} xati limitdan ({$maxAttempts}) oshdi. Bazada qoldirildi.");
                    } else {
                        $this->warn("[\033[33mXATOLIK\033[0m] RabbitMQ uzildi! Urinish: {$currentAttempt}/{$maxAttempts}");

                        // 2. 🔥 ENG ASOSIY DAVO: Ulanish uzilganini bilganimiz zahoti, O'LIK KABELNI KESAMIZ!
                        $connection->close();

                        sleep(3);
                        break; // Foreach ni to'xtatamiz. While yangidan aylanadi va yangi ulashish oladi.
                    }
                }
            }
        }
    }
}