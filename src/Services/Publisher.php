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
     */
    public function publish(string $routingKey, array $payload): void
    {
        $channel = $this->connection->connect();

        $exchange = config('micro-rabbitmq.exchange.name');
        $exchangeType = config('micro-rabbitmq.exchange.type');

        // Arxitektura qoidasi: Dasturchi Exchange ni qo'lda yaratmasligi uchun 
        // paket o'zi uni avtomatik tekshiradi va yaratadi.
        $channel->exchange_declare($exchange, $exchangeType, false, true, false);

        // Standartlashtirilgan JSON Payload (Metadata bilan)
        $messageBody = json_encode([
            'id' => Str::uuid()->toString(),
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            // Xabar server o'chib yonsa ham saqlanib qolishi uchun:
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT
        ]);

        $channel->basic_publish($message, $exchange, $routingKey);
    }
}