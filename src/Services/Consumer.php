<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\App;

class Consumer
{
    protected bool $isConsuming = true;

    public function __construct(protected RabbitMQConnection $connection)
    {
    }

    public function consume(): void
    {
        $channel = $this->connection->connect();

        $cachePath = App::basePath('bootstrap/cache/micro-events.php');
        $events = file_exists($cachePath) ? require $cachePath : [];

        if (empty($events)) {
            echo "Keshda xech qanday event topilmadi. Avval 'php artisan micro:cache' qiling.\n";
            return;
        }

        $defaultExchange = config('micro-rabbitmq.exchange.name');
        $defaultQueue = env('MICRO_RABBITMQ_QUEUE', config('app.name') . '_queue');

        // Barcha navbatlarni va DLX larni avtomatik yaratish
        $callbacks = [];
        foreach ($events as $event) {
            $targetExchange = $event['exchange'] ?? $defaultExchange;
            $targetQueue = $event['queue'] ?? $defaultQueue;

            // 1. O'lik xatlar uchun qabriston (DLX) yaratish
            $dlxExchange = $targetExchange . '_failed';
            $dlxQueue = $targetQueue . '_failed';

            $channel->exchange_declare($dlxExchange, 'topic', false, true, false);
            $channel->queue_declare($dlxQueue, false, true, false, false);
            $channel->queue_bind($dlxQueue, $dlxExchange, '#'); // Barcha xatolarni shu navbatga yig'adi

            // 2. Asosiy Exchange va Queue yaratish (DLX ga ulangan holda)
            $channel->exchange_declare($targetExchange, 'topic', false, true, false);

            // Queue ni xatolar qabristoniga bog'lash
            $args = new AMQPTable([
                'x-dead-letter-exchange' => $dlxExchange
            ]);
            $channel->queue_declare($targetQueue, false, true, false, false, false, $args);

            // 3. Routing Key bilan ulash (Binding)
            $channel->queue_bind($targetQueue, $targetExchange, $event['routing_key']);

            // Mappings for callback
            $callbacks[$targetQueue][$event['routing_key']] = $event['class'];
        }

        // Graceful Shutdown uchun signallarni ushlash (Kubernetes/Docker uchun)
        if (extension_loaded('pcntl')) {
            pcntl_async_signals(true);
            pcntl_signal(SIGINT, function () {
                $this->isConsuming = false; });
            pcntl_signal(SIGTERM, function () {
                $this->isConsuming = false; });
        }

        echo " [*] Microservice Event Bus ishga tushdi. Chiqish uchun CTRL+C bosing.\n";

        // Har bir navbat (Queue) uchun Consumerni ishga tushirish
        foreach ($callbacks as $queue => $routes) {
            $callback = function (AMQPMessage $msg) use ($routes) {
                $routingKey = $msg->getRoutingKey();
                $payload = json_decode($msg->body, true);
                $time = now()->format('Y-m-d H:i:s');

                if (isset($routes[$routingKey])) {
                    $handlerClass = $routes[$routingKey];
                    echo "[\033[33m{$time}\033[0m] Processing: {$routingKey} -> {$handlerClass}\n";

                    try {
                        $handler = app()->make($handlerClass);
                        $handler->handle($payload['data'] ?? []);
                        $msg->ack();
                        echo "[\033[32m" . now()->format('Y-m-d H:i:s') . "\033[0m] Processed:  {$routingKey}\n";
                    } catch (\Throwable $e) {
                        echo "[\033[31m" . now()->format('Y-m-d H:i:s') . "\033[0m] Failed:     {$routingKey} - " . $e->getMessage() . "\n";
                        Log::error("MicroRabbit Xatolik: " . $e->getMessage());

                        // MUHIM: Xatni navbatdan olib tashlab, avtomatik DLX (Qabriston) ga otish
                        $msg->nack(false);
                    }
                } else {
                    $msg->ack(); // Noma'lum xatni tozalash
                }
            };

            $channel->basic_qos(null, 1, null);
            $channel->basic_consume($queue, '', false, false, false, false, $callback);
        }

        // Worker Loop (Xavfsiz o'chish mantiqi bilan)
        while ($this->isConsuming && $channel->is_consuming()) {
            $channel->wait(null, true); // true = signallarni o'tkazib yuborish uchun
            usleep(100000); // 0.1 soniya kutish (CPU ni 100% ga chiqarmaslik uchun)
        }

        echo "\n [✓] Worker xavfsiz tarzda o'chirildi.\n";
        $this->connection->close();
    }
}