<?php

namespace Azizdev\MicroRabbit\Services;

use Illuminate\Support\Facades\App;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\Context;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Validator;
use Illuminate\Support\Str;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

class Consumer
{
    protected bool $isConsuming = true;

    public function __construct(
        protected RabbitMQConnection $connection,
        protected RetryStrategy $retryStrategy,
        protected Metrics $metrics
    ) {}

    public function consume(?string $specificQueue = null): void
    {
        $cachePath = App::basePath('bootstrap/cache/micro-events.php');
        $events = file_exists($cachePath) ? require $cachePath : [];

        if (empty($events)) {
            echo " [!] Keshda hech qanday event topilmadi. Avval 'php artisan micro:cache' qiling.\n";

            return;
        }

        $defaultExchange = config('micro-rabbitmq.exchange.name', 'micro_events');
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');
        $defaultQueue = env('MICRO_RABBITMQ_QUEUE', config('app.name').'_queue');
        $prefetchCount = max(1, (int) config('micro-rabbitmq.consumer.prefetch_count', env('MICRO_RABBITMQ_PREFETCH', 1)));

        $callbacks = [];
        // 1. Callback xaritasini oldindan tayyorlash
        foreach ($events as $event) {
            $targetExchange = $event['exchange'] ?? $defaultExchange;
            $targetQueue = $event['queue'] ?? $defaultQueue;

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

        if (empty($callbacks)) {
            $queueText = $specificQueue ? " [{$specificQueue}]" : '';
            echo " [!] Ishlatish uchun topilgan callback yo'q{$queueText}.\n";

            return;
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

        while ($this->isConsuming) {
            try {
                $channel = $this->connection->connect();

                // Broker restart bo'lsa ham navbat/infrastrukturani qayta tiklash uchun
                $declaredInfrastructure = [];
                foreach ($events as $event) {
                    $targetExchange = $event['exchange'] ?? $defaultExchange;
                    $targetQueue = $event['queue'] ?? $defaultQueue;
                    $infraKey = $targetExchange.'|'.$targetQueue;

                    if (! in_array($infraKey, $declaredInfrastructure, true)) {
                        $dlxExchange = $targetExchange.'_failed';
                        $dlxQueue = $targetQueue.'_failed';
                        $delayedQueue = $targetQueue.'_delayed';

                        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);
                        $channel->exchange_declare($dlxExchange, 'topic', false, true, false);

                        $channel->queue_declare($dlxQueue, false, true, false, false);
                        $channel->queue_bind($dlxQueue, $dlxExchange, $targetQueue);

                        $delayedArgs = new AMQPTable([
                            'x-dead-letter-exchange' => $targetExchange,
                            'x-dead-letter-routing-key' => $targetQueue,
                        ]);
                        $channel->queue_declare($delayedQueue, false, true, false, false, false, $delayedArgs);

                        $args = new AMQPTable([
                            'x-dead-letter-exchange' => $dlxExchange,
                            'x-dead-letter-routing-key' => $targetQueue,
                        ]);
                        $channel->queue_declare($targetQueue, false, true, false, false, false, $args);
                        $channel->queue_bind($targetQueue, $targetExchange, $targetQueue);

                        $declaredInfrastructure[] = $infraKey;
                    }

                    $channel->queue_bind($targetQueue, $targetExchange, $event['routing_key']);
                }

                foreach ($callbacks as $queue => $routes) {
                    $callback = function (AMQPMessage $msg) use ($routes, $channel, $queue) {
                        $payload = json_decode($msg->getBody(), true);
                        $payload = is_array($payload) ? $payload : [];
                        $routingKey = $msg->getRoutingKey() ?: ($payload['event'] ?? '');

                        $routeData = $routes[$routingKey] ?? null;
                        if ($routeData === null && isset($payload['event']) && is_string($payload['event'])) {
                            $payloadRoutingKey = $payload['event'];
                            $routeData = $routes[$payloadRoutingKey] ?? null;
                            if ($routeData !== null) {
                                $routingKey = $payloadRoutingKey;
                            }
                        }
                        $doneCacheKey = null;
                        $processingCacheKey = null;
                        $doneTtlSeconds = max(1, (int) config('micro-rabbitmq.features.idempotency_ttl_seconds', 86400));

                        if (config('micro-rabbitmq.features.tracing', true)) {
                            $traceId = $payload['trace_id'] ?? (string) Str::uuid();
                            Context::add('trace_id', $traceId);
                            // Log::withContext — barcha Log:: chaqiruvlarida trace_id avtomatik ko'rinadi
                            Log::withContext([
                                'trace_id'    => $traceId,
                                'queue'       => $queue,
                                'routing_key' => $routingKey,
                            ]);
                        }

                        if (config('micro-rabbitmq.features.idempotency', true)) {
                            $messageId = $payload['id'] ?? md5($msg->getBody());
                            $cachePrefix = 'micro_rabbit_msg_'.$messageId;
                            $doneCacheKey = $cachePrefix.'_done';
                            $processingCacheKey = $cachePrefix.'_processing';
                            $processingTtlSeconds = max(1, (int) config('micro-rabbitmq.features.idempotency_processing_ttl_seconds', 300));

                            if (Cache::has($doneCacheKey)) {
                                $msg->ack();
                                $this->metrics->increment('idempotency_duplicate_skipped', 1, ['routing_key' => $routingKey, 'queue' => $queue]);
                                echo "[\033[36m".now()->format('Y-m-d H:i:s')."\033[0m] Skipped:    {$routingKey} - Dublikat!\n";
                                Context::forget('trace_id');

                                return;
                            }

                            if (! Cache::add($processingCacheKey, true, now()->addSeconds($processingTtlSeconds))) {
                                $properties = [
                                    'content_type' => 'application/json',
                                    'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                                    'expiration' => '1000',
                                ];

                                if ($msg->has('application_headers')) {
                                    $properties['application_headers'] = $msg->get('application_headers');
                                }
                                if ($msg->has('reply_to')) {
                                    $properties['reply_to'] = $msg->get('reply_to');
                                }
                                if ($msg->has('correlation_id')) {
                                    $properties['correlation_id'] = $msg->get('correlation_id');
                                }

                                $channel->basic_publish(new AMQPMessage($msg->getBody(), $properties), '', $queue.'_delayed');
                                $msg->ack();
                                $this->metrics->increment('idempotency_lock_contention', 1, ['routing_key' => $routingKey, 'queue' => $queue]);
                                echo "[\033[36m".now()->format('Y-m-d H:i:s')."\033[0m] Waiting:    {$routingKey} - Boshqa worker ishlayapti, 1s kechiktirildi.\n";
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
                                        if ($processingCacheKey !== null) {
                                            Cache::forget($processingCacheKey);
                                        }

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
                                if ($doneCacheKey !== null) {
                                    Cache::put($doneCacheKey, true, now()->addSeconds($doneTtlSeconds));
                                }
                                if ($processingCacheKey !== null) {
                                    Cache::forget($processingCacheKey);
                                }

                                echo "[\033[32m".now()->format('Y-m-d H:i:s')."\033[0m] Processed:  {$routingKey}\n";

                            } catch (\Throwable $e) {
                                if ($processingCacheKey !== null) {
                                    Cache::forget($processingCacheKey);
                                }

                                $headers = [];
                                if ($msg->has('application_headers')) {
                                    $appHeaders = $msg->get('application_headers');
                                    if ($appHeaders instanceof AMQPTable) {
                                        $headers = $appHeaders->getNativeData();
                                    }
                                }

                                $retryCount = $headers['x-retry-count'] ?? 0;
                                $shouldRetry = $this->retryStrategy->shouldRetry($e, $config, (int) $retryCount);

                                // Konfigdagi dinamik chegaralarni ishlatamiz
                                if ($shouldRetry) {
                                    $delayMs = $this->retryStrategy->nextDelayMs((int) $retryCount, (int) $config['retryDelay']);
                                    $cleanHeaders = new AMQPTable(['x-retry-count' => $retryCount + 1]);

                                    $properties = [
                                        'content_type' => 'application/json',
                                        'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                                        'application_headers' => $cleanHeaders,
                                        'expiration' => (string) $delayMs,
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
                                    $this->metrics->increment('retry_scheduled', 1, ['routing_key' => $routingKey, 'queue' => $queue]);

                                    echo "[\033[35m".now()->format('Y-m-d H:i:s')."\033[0m] Retrying:   {$routingKey} - Urinish (".($retryCount + 1)."/{$config['maxRetries']}). Delay: {$delayMs}ms.\n";
                                } else {
                                    $msg->nack(false);
                                    $reason = $this->retryStrategy->noRetryReason($e, $config, (int) $retryCount);
                                    echo "[\033[31m".now()->format('Y-m-d H:i:s')."\033[0m] Failed:     {$routingKey} - {$reason}! Qabristonga ketdi.\n";
                                    Log::error("MicroRabbit Failed [{$routingKey}]: ".$e->getMessage());
                                    $this->metrics->increment('dlq_sent', 1, ['routing_key' => $routingKey, 'queue' => $queue]);
                                }
                            }
                        } else {
                            if ($processingCacheKey !== null) {
                                Cache::forget($processingCacheKey);
                            }

                            $msg->nack(false);
                            Log::warning("MicroRabbit route topilmadi va DLQ ga yuborildi: [{$routingKey}]");
                            $this->metrics->increment('dlq_sent', 1, ['routing_key' => $routingKey, 'queue' => $queue]);
                        }

                        Context::forget('trace_id');
                    };

                    $channel->basic_qos(null, $prefetchCount, null);
                    $channel->basic_consume($queue, '', false, false, false, false, $callback);
                }

                while ($this->isConsuming && $channel->is_consuming()) {
                    try {
                        $channel->wait(null, false, 5.0);
                    } catch (AMQPTimeoutException) {
                        // Timeout bo'lsa signal tekshiruvi uchun siklni davom ettiramiz
                    }
                }
            } catch (\Throwable $e) {
                if (! $this->isConsuming) {
                    break;
                }

                Log::error('MicroRabbit consumer reconnecting: '.$e->getMessage());
                echo " [!] RabbitMQ ulanishi uzildi, 3 soniyadan keyin qayta ulaniladi...\n";
                sleep(3);
            } finally {
                $this->connection->close();
            }
        }

        echo "\n [✓] Worker xavfsiz tarzda o'chirildi.\n";
    }
}
