<?php

namespace Azizdev\MicroRabbit\Services;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Illuminate\Support\Facades\Context;
use Illuminate\Support\Str;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use Throwable;

class Publisher
{
    /** @var array<int, true> */
    private array $confirmReadyChannels = [];

    /**
     * @var array<int, array{
     *     pending:int,
     *     pending_by_routing_key:array<string, int>,
     *     error:?string,
     *     last_flush_at:float,
     *     declared_exchanges:array<string, true>
     * }>
     */
    private array $confirmStates = [];

    public function __construct(
        protected RabbitMQConnection $connection,
        protected Metrics $metrics,
        protected ?CircuitBreaker $circuitBreaker = null
    ) {}

    public function __destruct()
    {
        try {
            $this->flushPendingConfirms();
        } catch (Throwable) {
            // Destructor ichida exception tashlamaymiz.
        }
    }

    /**
     * Odatdagi "Xatni otib unutish" (Asinxron Pub/Sub)
     */
    public function publish(string $routingKey, array $payload, ?string $exchange = null): void
    {
        $targetExchange = $exchange ?? config('micro-rabbitmq.exchange.name');

        $traceId = Context::get('trace_id') ?? (string) Str::uuid();
        Context::add('trace_id', $traceId);

        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'trace_id' => $traceId,
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        // === 🛡 OUTBOX PATTERN: XATNI BAZAGA YOZAMIZ VA TO'XTATAMIZ ===
        if (config('micro-rabbitmq.features.outbox.enabled', false)) {
            MicroOutbox::create([
                'exchange' => $targetExchange,
                'routing_key' => $routingKey,
                'payload' => json_decode($messageBody, true),
            ]);

            return; // 🛑 Baza bilan ish bitdi. RabbitMQ ga shu joyda otmaymiz!
        }

        // --- NORMAL PUBLISH (Agar outbox o'chiq bo'lsa) ---
        $channel = $this->connection->connect();
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');
        $publishTimeout = (float) config('micro-rabbitmq.features.publish_timeout_seconds', 5.0);
        $channelId = $this->ensureConfirmMode($channel);

        if (! isset($this->confirmStates[$channelId]['declared_exchanges'][$targetExchange])) {
            $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);
            $this->confirmStates[$channelId]['declared_exchanges'][$targetExchange] = true;
        }

        $channel->set_nack_handler(function (AMQPMessage $nackedMessage) use ($channelId): void {
            $this->confirmStates[$channelId]['error'] = 'Broker NACK qaytardi';
        });
        $channel->set_return_listener(function (int $replyCode, string $replyText, string $exchangeName, string $returnedRoutingKey, AMQPMessage $returnedMessage) use ($channelId): void {
            $this->confirmStates[$channelId]['error'] = "Broker return qildi: code={$replyCode}, text={$replyText}, exchange={$exchangeName}, routing_key={$returnedRoutingKey}";
        });

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
        ]);

        $channel->basic_publish($message, $targetExchange, $routingKey, true);

        $state = &$this->confirmStates[$channelId];
        $state['pending']++;
        $state['pending_by_routing_key'][$routingKey] = ($state['pending_by_routing_key'][$routingKey] ?? 0) + 1;

        $elapsedMs = (microtime(true) - $state['last_flush_at']) * 1000;
        if (
            $state['pending'] >= $this->publishConfirmBatchSize()
            || $elapsedMs >= $this->publishConfirmMaxWaitMs()
        ) {
            $this->flushChannelState($channel, $channelId, $publishTimeout);
        }
    }

    /**
     * RPC: Xat jo'natib, boshqa servisdan darhol javob kutish (Sinxron)
     *
     * * @param string $routingKey Xabar yuboriladigan manzil
     * @param  array  $payload  Yuboriladigan ma'lumot
     * @param  string|null  $exchange  Qaysi Exchange ga
     * @param  int  $timeout  Necha soniya javob kutish kerak? (Default: 5 soniya)
     * @return mixed Qaytarilgan javob
     */
    public function request(string $routingKey, array $payload, int $timeoutSeconds = 5)
    {
        // Circuit breaker: servis o'chiq bo'lsa darhol xato qaytaramiz (thread pool saqlanadi)
        if ($this->circuitBreaker !== null && ! $this->circuitBreaker->isAvailable($routingKey)) {
            $this->metrics->increment('circuit_breaker_rejected', 1, ['routing_key' => $routingKey]);
            throw new \RuntimeException(
                "MicroRabbit Circuit Breaker: [{$routingKey}] xizmati vaqtincha yopiq. ".
                'Keyinroq urinib ko\'ring.'
            );
        }

        // Publish oqimidan qolgan pending confirmlar bo'lsa oldin tozalaymiz.
        $this->flushPendingConfirms();

        $channel = $this->connection->connect();

        $response = null;
        $returnedMessage = null;
        $correlationId = (string) Str::uuid();
        $consumerTag = null;

        // 1. Vaqtinchalik navbat (Reply Queue) ochamiz
        [$replyQueue] = $channel->queue_declare('', false, false, true, true);

        // 2. Javob kelganda ishlaydigan mantiq
        $callback = function (AMQPMessage $msg) use (&$response, $correlationId) {
            if ($msg->get('correlation_id') === $correlationId) {
                $response = json_decode($msg->getBody(), true);
            }
        };

        $consumerTag = $channel->basic_consume($replyQueue, '', false, true, false, false, $callback);

        // 3. Xatni jo'natamiz
        $targetExchange = config('micro-rabbitmq.exchange.name', 'micro_events');
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');
        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);

        $channel->set_return_listener(function (int $replyCode, string $replyText, string $exchange, string $returnedRoutingKey, AMQPMessage $message) use (&$returnedMessage) {
            $returnedMessage = "Broker return qildi: code={$replyCode}, text={$replyText}, exchange={$exchange}, routing_key={$returnedRoutingKey}";
        });

        // Tracing ID ni qo'shamiz (boyagi zanjir uchun)
        $traceId = Context::get('trace_id') ?? (string) Str::uuid();
        Context::add('trace_id', $traceId);

        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'trace_id' => $traceId,
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        $msg = new AMQPMessage($messageBody, [
            'correlation_id' => $correlationId,
            'reply_to' => $replyQueue,
            'content_type' => 'application/json',
        ]);

        $channel->basic_publish($msg, $targetExchange, $routingKey, true);

        try {
            // 4. 🛡 QAT'IY KUTISH (TIMEOUT) MANTIG'I
            while ($response === null) {
                if ($returnedMessage !== null) {
                    $this->metrics->increment('rpc_routing_error', 1, ['routing_key' => $routingKey]);
                    throw new \RuntimeException("MicroRabbit RPC Routing Error: {$returnedMessage}");
                }

                // Javobni kutamiz. Agar $timeoutSeconds ichida kelmasa Exception otadi!
                $channel->wait(null, false, $timeoutSeconds);
            }

            $this->circuitBreaker?->recordSuccess($routingKey);
        } catch (AMQPTimeoutException $e) {
            // Yashirin xatolikni dasturchi tushunadigan ochiq xatolikka aylantiramiz
            $this->metrics->increment('rpc_timeout', 1, ['routing_key' => $routingKey]);
            $this->circuitBreaker?->recordFailure($routingKey);
            throw new \Exception("MicroRabbit RPC Timeout: [{$routingKey}] xizmatidan {$timeoutSeconds} soniya ichida javob kelmadi. Servis o'chgan yoki o'ta sekin ishlayapti.");
        } catch (\RuntimeException $e) {
            $this->circuitBreaker?->recordFailure($routingKey);
            throw $e;
        } finally {
            if ($consumerTag !== null) {
                try {
                    $channel->basic_cancel($consumerTag);
                } catch (\Throwable) {
                }
            }

            try {
                $channel->queue_delete($replyQueue);
            } catch (\Throwable) {
            }
        }

        $this->metrics->increment('rpc_success', 1, ['routing_key' => $routingKey]);

        return $response['data'] ?? null;
    }

    public function flushPendingConfirms(): void
    {
        if ($this->confirmStates === []) {
            return;
        }

        $publishTimeout = (float) config('micro-rabbitmq.features.publish_timeout_seconds', 5.0);
        $channel = $this->connection->connect();

        foreach (array_keys($this->confirmStates) as $channelId) {
            $this->flushChannelState($channel, (int) $channelId, $publishTimeout);
        }
    }

    private function ensureConfirmMode(AMQPChannel $channel): int
    {
        $channelId = spl_object_id($channel);
        if (isset($this->confirmReadyChannels[$channelId])) {
            return $channelId;
        }

        $channel->confirm_select();
        $this->confirmReadyChannels[$channelId] = true;

        $this->confirmStates[$channelId] = [
            'pending' => 0,
            'pending_by_routing_key' => [],
            'error' => null,
            'last_flush_at' => microtime(true),
            'declared_exchanges' => [],
        ];

        return $channelId;
    }

    private function flushChannelState(AMQPChannel $channel, int $channelId, float $publishTimeout): void
    {
        if (! isset($this->confirmStates[$channelId])) {
            return;
        }

        $state = &$this->confirmStates[$channelId];

        if ($state['pending'] === 0) {
            return;
        }

        $primaryRoutingKey = array_key_first($state['pending_by_routing_key']) ?? 'batch';

        try {
            $channel->wait_for_pending_acks_returns($publishTimeout);
        } catch (AMQPTimeoutException $e) {
            $this->metrics->increment('publish_timeout', 1, ['routing_key' => $primaryRoutingKey]);
            $this->resetPendingState($state);

            throw new \RuntimeException("MicroRabbit Publish Timeout: [{$primaryRoutingKey}] xabari {$publishTimeout} soniyada broker tomonidan tasdiqlanmadi.", 0, $e);
        }

        if ($state['error'] !== null) {
            $error = $state['error'];
            $this->metrics->increment('publish_error', 1, ['routing_key' => $primaryRoutingKey]);
            $this->resetPendingState($state);

            throw new \RuntimeException("MicroRabbit Publish Error: {$error}");
        }

        foreach ($state['pending_by_routing_key'] as $routingKey => $count) {
            $this->metrics->increment('publish_success', $count, ['routing_key' => $routingKey]);
        }

        $this->resetPendingState($state);
    }

    private function resetPendingState(array &$state): void
    {
        $state['pending'] = 0;
        $state['pending_by_routing_key'] = [];
        $state['error'] = null;
        $state['last_flush_at'] = microtime(true);
    }

    private function publishConfirmBatchSize(): int
    {
        return max(1, (int) config('micro-rabbitmq.features.publish_confirm_batch_size', 1));
    }

    private function publishConfirmMaxWaitMs(): int
    {
        return max(1, (int) config('micro-rabbitmq.features.publish_confirm_max_wait_ms', 10));
    }
}
