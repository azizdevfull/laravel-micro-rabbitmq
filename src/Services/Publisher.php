<?php

namespace Azizdev\MicroRabbit\Services;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Illuminate\Support\Facades\Context;
use Illuminate\Support\Str;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;

class Publisher
{
    public function __construct(protected RabbitMQConnection $connection) {}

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
        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
        ]);

        $channel->basic_publish($message, $targetExchange, $routingKey);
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
        $channel = $this->connection->connect();

        $response = null;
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

        $channel->basic_publish($msg, $targetExchange, $routingKey);

        try {
            // 4. 🛡 QAT'IY KUTISH (TIMEOUT) MANTIG'I
            while (! $response) {
                // Javobni kutamiz. Agar $timeoutSeconds ichida kelmasa Exception otadi!
                $channel->wait(null, false, $timeoutSeconds);
            }
        } catch (AMQPTimeoutException $e) {
            // Yashirin xatolikni dasturchi tushunadigan ochiq xatolikka aylantiramiz
            throw new \Exception("MicroRabbit RPC Timeout: [{$routingKey}] xizmatidan {$timeoutSeconds} soniya ichida javob kelmadi. Servis o'chgan yoki o'ta sekin ishlayapti.");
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

        return $response['data'] ?? null;
    }
}
