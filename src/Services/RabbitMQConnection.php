<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Channel\AMQPChannel;
use Exception;
use Illuminate\Support\Facades\Log;

class RabbitMQConnection
{
    protected ?AMQPStreamConnection $connection = null;
    protected ?AMQPChannel $channel = null;

    /**
     * RabbitMQ'ga ulanish va Kanalni qaytarish (Singleton)
     */
    public function connect(): AMQPChannel
    {
        // Agar ulanish va kanal allaqachon ochiq bo'lsa, o'shani qaytaramiz (Yashin tezligi)
        if ($this->connection && $this->connection->isConnected() && $this->channel && $this->channel->is_open()) {
            return $this->channel;
        }

        try {
            $heartbeat = config('micro-rabbitmq.connection.heartbeat', 30);

            // 1. TIZIMGA ULANAMIZ (KABEL) - Heartbeat bilan
            $this->connection = new AMQPStreamConnection(
                config('micro-rabbitmq.connection.host', '127.0.0.1'),
                config('micro-rabbitmq.connection.port', 5672),
                config('micro-rabbitmq.connection.user', 'guest'),
                config('micro-rabbitmq.connection.password', 'guest'),
                config('micro-rabbitmq.connection.vhost', '/'),
                false,
                'AMQPLAIN',
                null,
                'en_US',
                3.0,
                $heartbeat * 2,
                null,
                true,
                $heartbeat
            );

            // 2. 🛡 ASOSIY TUZATISH: Kabel ichidan KANAL ochamiz va shuni qaytaramiz!
            $this->channel = $this->connection->channel();

            return $this->channel;

        } catch (Exception $e) {
            Log::error('MicroRabbit Connection Error: ' . $e->getMessage());
            throw $e;
        }
    }

    /**
     * Ulanishlarni xavfsiz yopish
     */
    public function close(): void
    {
        if ($this->channel && $this->channel->is_open()) {
            $this->channel->close();
        }

        if ($this->connection && $this->connection->isConnected()) {
            $this->connection->close();
        }
    }
}