<?php

namespace Azizdev\MicroRabbit\Services;

use Illuminate\Support\Facades\App;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\Context;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Validator;
use Illuminate\Support\Str;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

class Consumer
{
    protected bool $isConsuming = true;

    public function __construct(protected RabbitMQConnection $connection) {}

    public function consume(?string $specificQueue = null): void
    {
        $channel = $this->connection->connect();

        $cachePath = App::basePath('bootstrap/cache/micro-events.php');
        $events = file_exists($cachePath) ? require $cachePath : [];

        if (empty($events)) {
            echo " [!] Keshda hech qanday event topilmadi. Avval 'php artisan micro:cache' qiling.\n";

            return;
        }

        $defaultExchange = config('micro-rabbitmq.exchange.name', 'micro_events');
        $defaultQueue = env('MICRO_RABBITMQ_QUEUE', config('app.name').'_queue');

        $callbacks = [];
        $declaredInfrastructure = [];

        // 1. INFRATUZILMANI QURISH
        foreach ($events as $event) {
            $targetExchange = $event['exchange'] ?? $defaultExchange;
            $targetQueue = $event['queue'] ?? $defaultQueue;
            $infraKey = $targetExchange.'|'.$targetQueue;

            if (! in_array($infraKey, $declaredInfrastructure)) {
                $dlxExchange = $targetExchange.'_failed';
                $dlxQueue = $targetQueue.'_failed';
                $delayedQueue = $targetQueue.'_delayed';

                $channel->exchange_declare($targetExchange, 'topic', false, true, false);
                $channel->exchange_declare($dlxExchange, 'topic', false, true, false);

                $channel->queue_declare($dlxQueue, false, true, false, false);
                $channel->queue_bind($dlxQueue, $dlxExchange, '#');

                $delayedArgs = new AMQPTable([
                    'x-dead-letter-exchange' => $targetExchange,
                    'x-dead-letter-routing-key' => $targetQueue,
                    'x-message-ttl' => config('micro-rabbitmq.retry.delay_ms', 10000), // Default fallback
                ]);
                $channel->queue_declare($delayedQueue, false, true, false, false, false, $delayedArgs);

                $args = new AMQPTable(['x-dead-letter-exchange' => $dlxExchange]);
                $channel->queue_declare($targetQueue, false, true, false, false, false, $args);

                $channel->queue_bind($targetQueue, $targetExchange, $targetQueue);

                $declaredInfrastructure[] = $infraKey;
            }

            $channel->queue_bind($targetQueue, $targetExchange, $event['routing_key']);

            if ($specificQueue === null || $specificQueue === $targetQueue) {
                // DIQQAT: Endi Class bilan birga uning tayyor Konfigini ham saqlab olamiz!
                $callbacks[$targetQueue][$event['routing_key']] = [
                    'class' => $event['class'],
                    'config' => $event['config'] ?? [
                        'maxRetries' => config('micro-rabbitmq.retry.max_attempts', 3),
                        'retryDelay' => config('micro-rabbitmq.retry.delay_ms', 10000),
                        'isRetryEnabled' => config('micro-rabbitmq.retry.enabled', true),
                        'hasRules' => false,
                    ],
                ];
            }
        }

        if (extension_loaded('pcntl')) {
            pcntl_async_signals(true);
            $shutdownHandler = function () {
                $this->isConsuming = false;
            };
            pcntl_signal(SIGINT, $shutdownHandler);
            pcntl_signal(SIGTERM, $shutdownHandler);
        }

        $mode = $specificQueue ? "Navbat: [{$specificQueue}]" : '[Barcha navbatlar]';
        echo " [*] Microservice Event Bus ishga tushdi {$mode}. Chiqish uchun CTRL+C bosing.\n";

        // 2. YASHIN TEZLIGIDAGI WORKER
        foreach ($callbacks as $queue => $routes) {
            $callback = function (AMQPMessage $msg) use ($routes, $channel, $queue) {
                $payload = json_decode($msg->getBody(), true);
                $routingKey = $payload['event'] ?? $msg->getRoutingKey();

                $routeData = $routes[$routingKey] ?? null;

                if (config('micro-rabbitmq.features.tracing', true)) {
                    $traceId = $payload['trace_id'] ?? (string) Str::uuid();
                    Context::add('trace_id', $traceId);
                }

                if (config('micro-rabbitmq.features.idempotency', true)) {
                    $messageId = $payload['id'] ?? md5($msg->getBody());
                    $cacheKey = 'micro_rabbit_msg_'.$messageId;

                    if (Cache::has($cacheKey)) {
                        $msg->ack();
                        echo "[\033[36m".now()->format('Y-m-d H:i:s')."\033[0m] Skipped:    {$routingKey} - Dublikat!\n";
                        Context::forget('trace_id');

                        return;
                    }
                }

                if ($routeData) {
                    $handlerClass = $routeData['class'];
                    $config = $routeData['config']; // Xotiradan tayyor raqamlarni olamiz!

                    $handlerInstance = app()->make($handlerClass);

                    echo "[\033[33m".now()->format('Y-m-d H:i:s')."\033[0m] Processing: {$routingKey} -> {$handlerClass}\n";

                    try {
                        // Bojxona tekshiruvi ham tezlashdi (hasRules xotiradan keladi)
                        if ($config['hasRules']) {
                            $validator = Validator::make($payload['data'] ?? [], $handlerInstance->rules());
                            if ($validator->fails()) {
                                $msg->nack(false);
                                $errorList = json_encode($validator->errors()->messages());
                                echo "[\033[31m".now()->format('Y-m-d H:i:s')."\033[0m] Invalid:    {$routingKey} - Qoidabuzar Data! -> {$errorList}\n";
                                Log::warning("MicroRabbit Validation Failed [{$routingKey}]: {$errorList}");
                                Context::forget('trace_id');

                                return;
                            }
                        }

                        $result = $handlerInstance->handle($payload['data'] ?? []);

                        if ($msg->has('reply_to') && $msg->has('correlation_id')) {
                            $replyMessage = new AMQPMessage(json_encode(['data' => $result]), [
                                'correlation_id' => $msg->get('correlation_id'),
                                'content_type' => 'application/json',
                            ]);
                            $channel->basic_publish($replyMessage, '', $msg->get('reply_to'));
                        }

                        $msg->ack();

                        if (isset($cacheKey)) {
                            Cache::put($cacheKey, true, 86400);
                        }

                        echo "[\033[32m".now()->format('Y-m-d H:i:s')."\033[0m] Processed:  {$routingKey}\n";

                    } catch (\Throwable $e) {

                        $headers = [];
                        if ($msg->has('application_headers')) {
                            $appHeaders = $msg->get('application_headers');
                            if ($appHeaders instanceof AMQPTable) {
                                $headers = $appHeaders->getNativeData();
                            }
                        }

                        $retryCount = $headers['x-retry-count'] ?? 0;

                        // Konfigdagi dinamik chegaralarni ishlatamiz
                        if ($config['isRetryEnabled'] && $retryCount < $config['maxRetries']) {
                            $cleanHeaders = new AMQPTable(['x-retry-count' => $retryCount + 1]);

                            $properties = [
                                'content_type' => 'application/json',
                                'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                                'application_headers' => $cleanHeaders,
                                'expiration' => (string) $config['retryDelay'],
                            ];

                            if ($msg->has('reply_to')) {
                                $properties['reply_to'] = $msg->get('reply_to');
                            }
                            if ($msg->has('correlation_id')) {
                                $properties['correlation_id'] = $msg->get('correlation_id');
                            }

                            $newMessage = new AMQPMessage($msg->getBody(), $properties);

                            $channel->basic_publish($newMessage, '', $queue.'_delayed');
                            $msg->ack();

                            echo "[\033[35m".now()->format('Y-m-d H:i:s')."\033[0m] Retrying:   {$routingKey} - Urinish (".($retryCount + 1)."/{$config['maxRetries']}).\n";
                        } else {
                            $msg->nack(false);
                            $reason = ! $config['isRetryEnabled'] ? "Retry o'chirilgan" : 'Limit tugadi';
                            echo "[\033[31m".now()->format('Y-m-d H:i:s')."\033[0m] Failed:     {$routingKey} - {$reason}! Qabristonga ketdi.\n";
                            Log::error("MicroRabbit Failed [{$routingKey}]: ".$e->getMessage());
                        }
                    }
                } else {
                    $msg->ack();
                }

                Context::forget('trace_id');
            };

            $channel->basic_qos(null, 1, null);
            $channel->basic_consume($queue, '', false, false, false, false, $callback);
        }

        while ($this->isConsuming && $channel->is_consuming()) {
            $channel->wait(null, true);
            usleep(100000);
        }

        echo "\n [✓] Worker xavfsiz tarzda o'chirildi.\n";
        $this->connection->close();
    }
}
