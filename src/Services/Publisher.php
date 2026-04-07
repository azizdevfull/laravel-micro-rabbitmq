<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Message\AMQPMessage;
use Illuminate\Support\Str;
use Illuminate\Support\Facades\Context;
class Publisher
{
    public function __construct(protected RabbitMQConnection $connection)
    {
    }

    /**
     * Odatdagi "Xatni otib unutish" (Asinxron Pub/Sub)
     */
    public function publish(string $routingKey, array $payload, ?string $exchange = null): void
    {
        $channel = $this->connection->connect();

        $targetExchange = $exchange ?? config('micro-rabbitmq.exchange.name');
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');

        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);

        // 1. Zanjir ID sini topamiz yoki yangi yaratamiz
        $traceId = Context::get('trace_id') ?? (string) Str::uuid();
        Context::add('trace_id', $traceId); // O'zimizning loglarga ham tushishi uchun

        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'trace_id' => $traceId, // 🛡 GLOBAL PASPORT QO'SHILDI
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT
        ]);

        $channel->basic_publish($message, $targetExchange, $routingKey);
        // $this->connection->close();
    }

    /**
     * RPC: Xat jo'natib, boshqa servisdan darhol javob kutish (Sinxron)
     * * @param string $routingKey Xabar yuboriladigan manzil
     * @param array $payload Yuboriladigan ma'lumot
     * @param string|null $exchange Qaysi Exchange ga
     * @param int $timeout Necha soniya javob kutish kerak? (Default: 5 soniya)
     * @return mixed Qaytarilgan javob
     */
    public function request(string $routingKey, array $payload, ?string $exchange = null, int $timeout = 5)
    {
        $channel = $this->connection->connect();

        $targetExchange = $exchange ?? config('micro-rabbitmq.exchange.name');
        $channel->exchange_declare($targetExchange, 'topic', false, true, false);

        // RPC uchun noyob ID va vaqtinchalik Callback Queue (Javob kutish navbati)
        $correlationId = (string) Str::uuid();
        list($callbackQueue, , ) = $channel->queue_declare('', false, false, true, false); // Auto-delete queue

        $response = null;

        // Vaqtinchalik navbatni eshitishni boshlaymiz
        $channel->basic_consume($callbackQueue, '', false, true, false, false, function (AMQPMessage $msg) use (&$response, $correlationId) {
            if ($msg->get('correlation_id') === $correlationId) {
                $parsedBody = json_decode($msg->body, true);
                $response = $parsedBody['data'] ?? null;
            }
        });

        // Xatni otamiz (ichiga javob qayerga kelishini qistrib qo'yamiz)
        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            'correlation_id' => $correlationId,
            'reply_to' => $callbackQueue // Javobni mana shu navbatga tashla
        ]);

        $channel->basic_publish($message, $targetExchange, $routingKey);

        // KUTISH MANTIG'I (Timeoutgacha yoki javob kelguncha kutadi)
        $startTime = time();
        while (!$response && (time() - $startTime) < $timeout) {
            $channel->wait(null, false, $timeout);
        }

        // $this->connection->close();
        return $response;
    }
}