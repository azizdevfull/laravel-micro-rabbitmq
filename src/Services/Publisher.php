<?php

namespace Azizdev\MicroRabbit\Services;


use PhpAmqpLib\Message\AMQPMessage;
use Illuminate\Support\Str;

class Publisher
{
    public function __construct(protected RabbitMQConnection $connection)
    {
    }

    /**
     * Eventni RabbitMQ ga yuborish
     *
     * @param string $routingKey (masalan: 'order.created')
     * @param array $payload (Yuborilayotgan data)
     * @param string|null $exchange (Maxsus Exchange nomi, kiritilmasa configdan oladi)
     */
    public function publish(string $routingKey, array $payload, ?string $exchange = null): void
    {
        $channel = $this->connection->connect();

        // Agar dasturchi maxsus Exchange bersa shuni ishlatamiz, bo'lmasa default
        $targetExchange = $exchange ?? config('micro-rabbitmq.exchange.name');
        $exchangeType = config('micro-rabbitmq.exchange.type');

        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);

        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT
        ]);

        $channel->basic_publish($message, $targetExchange, $routingKey);
    }
}