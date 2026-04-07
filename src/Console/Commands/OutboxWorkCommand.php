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

        $channel = $connection->connect();

        while (true) {
            // Bir urunishda bazadan 100 ta eng eski xatni olamiz
            $messages = MicroOutbox::orderBy('id', 'asc')->limit(100)->get();

            if ($messages->isEmpty()) {
                sleep(1); // Bazani charchatmaslik uchun xat yo'q bo'lsa 1 soniya uxlaydi
                continue;
            }

            foreach ($messages as $msg) {
                try {
                    $channel->exchange_declare($msg->exchange, 'topic', false, true, false);

                    $amqpMessage = new AMQPMessage(json_encode($msg->payload), [
                        'content_type' => 'application/json',
                        'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT
                    ]);

                    $channel->basic_publish($amqpMessage, $msg->exchange, $msg->routing_key);

                    // RabbitMQ ga muvaffaqiyatli otilsa, bazadan o'chiramiz!
                    MicroOutbox::where('id', $msg->id)->delete();

                    $this->line("[\033[32mYUBORILDI\033[0m] {$msg->routing_key} (ID: {$msg->payload['id']})");

                } catch (\Exception $e) {
                    $this->error("Xatolik: RabbitMQ ga ulanib bo'lmadi! " . $e->getMessage());
                    // RabbitMQ uzilsa, Loop to'xtaydi. Xatlar jadvalda xavfsiz qolaveradi!
                    sleep(3);
                    break;
                }
            }
        }
    }
}