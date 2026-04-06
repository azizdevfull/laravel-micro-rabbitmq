<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Channel\AMQPChannel;

class RabbitMQConnection
{
    protected ?AMQPStreamConnection $connection = null;
    protected ?AMQPChannel $channel = null;

    /**
     * RabbitMQ ga ulanish va kanalni ochish
     */
    public function connect(): AMQPChannel
    {
        if (!$this->connection) {
            $this->connection = new AMQPStreamConnection(
                config('micro-rabbitmq.connection.host'),
                config('micro-rabbitmq.connection.port'),
                config('micro-rabbitmq.connection.user'),
                config('micro-rabbitmq.connection.password'),
                config('micro-rabbitmq.connection.vhost')
            );
        }

        if (!$this->channel) {
            $this->channel = $this->connection->channel();
        }

        return $this->channel;
    }

    /**
     * Jarayon tugaganda ulanishni xavfsiz yopish
     */
    public function close(): void
    {
        $this->channel?->close();
        $this->connection?->close();
    }
}