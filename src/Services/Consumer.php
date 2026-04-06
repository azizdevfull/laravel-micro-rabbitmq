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

    /**
     * Xabarlarni qabul qilish (Worker)
     *
     * @param string|null $specificQueue - Faqat ma'lum bir navbatni eshitish uchun
     */
    public function consume(?string $specificQueue = null): void
    {
        $channel = $this->connection->connect();

        $cachePath = App::basePath('bootstrap/cache/micro-events.php');
        $events = file_exists($cachePath) ? require $cachePath : [];

        if (empty($events)) {
            echo " [!] Keshda hech qanday event topilmadi. Avval 'php artisan micro:cache' komandasini ishga tushiring.\n";
            return;
        }

        $defaultExchange = config('micro-rabbitmq.exchange.name');
        $defaultQueue = env('MICRO_RABBITMQ_QUEUE', config('app.name') . '_queue');

        $callbacks = [];
        $declaredInfrastructure = []; // Optimizatsiya: Bir marta yaratilgan navbatlarni saqlash

        // 1. Barcha infratuzilmani (Exchange, Queue, DLX) ro'yxatdan o'tkazish
        foreach ($events as $event) {
            $targetExchange = $event['exchange'] ?? $defaultExchange;
            $targetQueue = $event['queue'] ?? $defaultQueue;

            $infraKey = $targetExchange . '|' . $targetQueue;

            // Navbat va Exchange'larni faqat bir marta e'lon qilamiz (Tezlik uchun)
            if (!in_array($infraKey, $declaredInfrastructure)) {
                // DLX (O'lik xatlar) infratuzilmasi
                $dlxExchange = $targetExchange . '_failed';
                $dlxQueue = $targetQueue . '_failed';

                $channel->exchange_declare($dlxExchange, 'topic', false, true, false);
                $channel->queue_declare($dlxQueue, false, true, false, false);
                $channel->queue_bind($dlxQueue, $dlxExchange, '#'); // Barcha xatolar tutib olinadi

                // Asosiy infratuzilma (DLX ga ulangan holda)
                $channel->exchange_declare($targetExchange, 'topic', false, true, false);
                $args = new AMQPTable(['x-dead-letter-exchange' => $dlxExchange]);
                $channel->queue_declare($targetQueue, false, true, false, false, false, $args);

                $declaredInfrastructure[] = $infraKey;
            }

            // Routing Key bilan ulanish doim bajariladi
            $channel->queue_bind($targetQueue, $targetExchange, $event['routing_key']);

            // Agar maxsus navbat so'ralgan bo'lsa, faqat shularni callback'ga yig'amiz
            if ($specificQueue === null || $specificQueue === $targetQueue) {
                $callbacks[$targetQueue][$event['routing_key']] = $event['class'];
            }
        }

        // Agar so'ralgan navbat bo'yicha hech qanday event topilmasa
        if (empty($callbacks)) {
            $queueName = $specificQueue ?? 'Barcha navbatlar';
            echo " [!] '{$queueName}' uchun eshituvchi (Consumer) klasslar topilmadi.\n";
            return;
        }

        // 2. Graceful Shutdown (Xavfsiz o'chish) signallarini ushlash
        if (extension_loaded('pcntl')) {
            pcntl_async_signals(true);
            $shutdownHandler = function () {
                $this->isConsuming = false;
            };
            pcntl_signal(SIGINT, $shutdownHandler);
            pcntl_signal(SIGTERM, $shutdownHandler);
        }

        $mode = $specificQueue ? "Navbat: [{$specificQueue}]" : "[Barcha navbatlar]";
        echo " [*] Microservice Event Bus ishga tushdi {$mode}. Chiqish uchun CTRL+C bosing.\n";

        // 3. Eshitishni boshlash (Consume)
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

                        $msg->ack(); // Muvaffaqiyatli o'qildi
                        echo "[\033[32m" . now()->format('Y-m-d H:i:s') . "\033[0m] Processed:  {$routingKey}\n";
                    } catch (\Throwable $e) {
                        echo "[\033[31m" . now()->format('Y-m-d H:i:s') . "\033[0m] Failed:     {$routingKey} - " . $e->getMessage() . "\n";
                        Log::error("MicroRabbit Xatolik: " . $e->getMessage());

                        // Xatolik bo'lsa, Dead Letter Exchange'ga uloqtirish
                        $msg->nack(false);
                    }
                } else {
                    $msg->ack(); // Noma'lum xatni tozalash
                }
            };

            $channel->basic_qos(null, 1, null);
            $channel->basic_consume($queue, '', false, false, false, false, $callback);
        }

        // 4. Worker Loop
        while ($this->isConsuming && $channel->is_consuming()) {
            $channel->wait(null, true);
            usleep(100000); // 0.1 soniya kutish
        }

        // Dastur yakuni
        echo "\n [✓] Worker xavfsiz tarzda o'chirildi.\n";
        $this->connection->close();
    }
}