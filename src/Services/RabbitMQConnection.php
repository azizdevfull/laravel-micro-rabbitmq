<?php

namespace Azizdev\MicroRabbit\Services;

use Exception;
use Illuminate\Support\Facades\Log;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;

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
            Log::error('MicroRabbit Connection Error: '.$e->getMessage());
            throw $e;
        }
    }

    /**
     * Ulanishlarni xavfsiz yopish va tozalash
     */
    public function close(): void
    {
        try {
            if ($this->channel && $this->channel->is_open()) {
                $this->channel->close();
            }
            if ($this->connection && $this->connection->isConnected()) {
                $this->connection->close();
            }
        } catch (Exception $e) {
            // Agar server tomondan allaqachon uzib yuborilgan bo'lsa, xato beradi.
            // Biz buni jimgina o'tkazib yuboramiz.
        } finally {
            // 🔥 ENG ASOSIYSI: Xotirani tozalaymiz, keyingi safar YANGI ulanish ochilishi uchun!
            $this->channel = null;
            $this->connection = null;
        }
    }
}
