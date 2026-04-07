<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\App;
use Illuminate\Support\Facades\Context;
class Consumer
{
    protected bool $isConsuming = true;
    protected int $maxRetries = 3;
    protected int $retryDelay = 10000; // 10 Soniya kutish zali

    public function __construct(protected RabbitMQConnection $connection)
    {
    }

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
        $declaredInfrastructure = [];

        foreach ($events as $event) {
            $targetExchange = $event['exchange'] ?? $defaultExchange;
            $targetQueue = $event['queue'] ?? $defaultQueue;
            $infraKey = $targetExchange . '|' . $targetQueue;

            if (!in_array($infraKey, $declaredInfrastructure)) {
                $dlxExchange = $targetExchange . '_failed';
                $dlxQueue = $targetQueue . '_failed';
                $delayedQueue = $targetQueue . '_delayed';

                // 1-QADAM: Barcha Exchange'larni (Pochta markazlarini) qurish
                $channel->exchange_declare($targetExchange, 'topic', false, true, false); // Asosiy
                $channel->exchange_declare($dlxExchange, 'topic', false, true, false); // Qabriston

                // 2-QADAM: Barcha Queue'larni (Qutilarni) yasash
                // 2.a - Qabriston qutisi
                $channel->queue_declare($dlxQueue, false, true, false, false);

                // 2.b - Asosiy quti (DLX ga ulangan holda)
                $args = new AMQPTable(['x-dead-letter-exchange' => $dlxExchange]);
                $channel->queue_declare($targetQueue, false, true, false, false, false, $args);

                // 2.c - Kutish zali qutisi (Asosiy Exchange va Queue'ga qaytaradigan qilib)
                $delayedArgs = new AMQPTable([
                    'x-dead-letter-exchange' => $targetExchange,
                    'x-dead-letter-routing-key' => $targetQueue,
                    'x-message-ttl' => $this->retryDelay
                ]);
                $channel->queue_declare($delayedQueue, false, true, false, false, false, $delayedArgs);

                // 3-QADAM: Endi bemalol Ulanishlarni (Bindings) amalga oshiramiz!
                $channel->queue_bind($dlxQueue, $dlxExchange, '#'); // Barcha xatolarni qabristonga burish

                // MUHIM: Kutish zalidan xat qaytib kelganda faqat aniq shu navbatga tushishi kafolati
                $channel->queue_bind($targetQueue, $targetExchange, $targetQueue);

                $declaredInfrastructure[] = $infraKey;
            }

            $channel->queue_bind($targetQueue, $targetExchange, $event['routing_key']);

            if ($specificQueue === null || $specificQueue === $targetQueue) {
                $callbacks[$targetQueue][$event['routing_key']] = $event['class'];
            }
        }

        // GRACEFUL SHUTDOWN (Kubernetes/Docker o'chirish signallarini ushlash)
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

        // WORKER MANTIG'I
        foreach ($callbacks as $queue => $routes) {
            $callback = function (AMQPMessage $msg) use ($routes, $channel, $queue) {
                $payload = json_decode($msg->body, true);
                $routingKey = $payload['event'] ?? $msg->getRoutingKey();

                // 1. ZANJIR PASPORTINI OLAMIZ VA LARAVELGA TANITAMIZ
                $traceId = $payload['trace_id'] ?? (string) \Illuminate\Support\Str::uuid();
                Context::add('trace_id', $traceId);

                // 1. XATNING PASPORTINI OLAMIZ (Agar ID yo'q bo'lsa, xat tana qismini hash qilamiz)
                $messageId = $payload['id'] ?? md5($msg->body);
                $cacheKey = 'micro_rabbit_msg_' . $messageId;

                // 2. QOROVUL TEKSHIRUVI (Dublikatni qaytarish)
                if (\Illuminate\Support\Facades\Cache::has($cacheKey)) {
                    $msg->ack(); // RabbitMQ ga "ishlab bo'ldim" deb aldaymiz, aslida o'qimaymiz!
                    echo "[\033[36m" . now()->format('Y-m-d H:i:s') . "\033[0m] Skipped:    {$routingKey} - Dublikat ushlandi! (ID: {$messageId})\n";
                    return; // Jarayonni shu yerdan to'xtatamiz!
                }

                if (isset($routes[$routingKey])) {
                    $handlerClass = $routes[$routingKey];
                    echo "[\033[33m" . now()->format('Y-m-d H:i:s') . "\033[0m] Processing: {$routingKey} -> {$handlerClass}\n";

                    try {
                        $handler = app()->make($handlerClass);
                        // 🛡 BOJXONA NAZORATI (Payload Validation)
                        if (method_exists($handler, 'rules')) {
                            $validator = \Illuminate\Support\Facades\Validator::make(
                                $payload['data'] ?? [],
                                $handler->rules()
                            );

                            if ($validator->fails()) {
                                $msg->nack(false); // To'g'ridan-to'g'ri Qabristonga otamiz! (Kutish zaliga kirmaydi)

                                $errorList = json_encode($validator->errors()->messages());
                                echo "[\033[31m" . now()->format('Y-m-d H:i:s') . "\033[0m] Invalid:    {$routingKey} - Qoidabuzar Data! -> {$errorList}\n";
                                Log::warning("MicroRabbit Validation Failed [{$routingKey}]: {$errorList}");
                                return; // Jarayonni shu yerda to'xtatamiz
                            }
                        }

                        // Agar bojxonadan o'tsa (yoki rules yozilmagan bo'lsa), odatdagidek ishlashni davom etadi
                        $result = $handler->handle($payload['data'] ?? []);

                        // RPC: Javobni egasiga qaytarish (agar so'ralgan bo'lsa)
                        if ($msg->has('reply_to') && $msg->has('correlation_id')) {
                            $replyMessage = new AMQPMessage(json_encode(['data' => $result]), [
                                'correlation_id' => $msg->get('correlation_id'),
                                'content_type' => 'application/json'
                            ]);
                            $channel->basic_publish($replyMessage, '', $msg->get('reply_to'));
                        }

                        $msg->ack();

                        // 3. ISH BITDI - PASPORTNI DAFTARGA YOZAMIZ (Masalan 24 soatga)
                        // Faqat muvaffaqiyatli ishlasagina yoziladi, xato qilsa Retry imkoni qolishi uchun yozilmaydi!
                        \Illuminate\Support\Facades\Cache::put($cacheKey, true, 86400);

                        echo "[\033[32m" . now()->format('Y-m-d H:i:s') . "\033[0m] Processed:  {$routingKey}\n";

                    } catch (\Throwable $e) {

                        // DELAYED RETRY MANTIG'I (Bu qism o'zgarishsiz qoladi...)
                        $headers = [];
                        if ($msg->has('application_headers')) {
                            $appHeaders = $msg->get('application_headers');
                            if ($appHeaders instanceof AMQPTable) {
                                $headers = $appHeaders->getNativeData();
                            }
                        }

                        $retryCount = $headers['x-retry-count'] ?? 0;

                        if ($retryCount < $this->maxRetries) {
                            $cleanHeaders = new AMQPTable(['x-retry-count' => $retryCount + 1]);

                            $properties = [
                                'content_type' => 'application/json',
                                'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                                'application_headers' => $cleanHeaders
                            ];

                            if ($msg->has('reply_to'))
                                $properties['reply_to'] = $msg->get('reply_to');
                            if ($msg->has('correlation_id'))
                                $properties['correlation_id'] = $msg->get('correlation_id');

                            $newMessage = new AMQPMessage($msg->body, $properties);

                            $channel->basic_publish($newMessage, '', $queue . '_delayed');
                            $msg->ack();

                            echo "[\033[35m" . now()->format('Y-m-d H:i:s') . "\033[0m] Retrying:   {$routingKey} - Urinish (" . ($retryCount + 1) . "/{$this->maxRetries}). 10 soniyadan so'ng qaytadi.\n";
                        } else {
                            $msg->nack(false);
                            echo "[\033[31m" . now()->format('Y-m-d H:i:s') . "\033[0m] Failed:     {$routingKey} - Limit tugadi! Qabristonga ketdi.\n";
                            Log::error("MicroRabbit Limit tugadi: " . $e->getMessage());
                        }
                    }
                } else {
                    $msg->ack();
                }
                // 2. ISH BITDI - LARAVEL XOTIRASINI TOZALAYMIZ (Keyingi xat uchun)
                Context::forget('trace_id');
            };

            $channel->basic_qos(null, 1, null);
            $channel->basic_consume($queue, '', false, false, false, false, $callback);
        }

        // LOOP (Aylanma)
        while ($this->isConsuming && $channel->is_consuming()) {
            $channel->wait(null, true);
            usleep(100000);
        }

        echo "\n [✓] Worker xavfsiz tarzda o'chirildi.\n";
        // $this->connection->close();
    }
}