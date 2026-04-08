<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use ReflectionProperty;

class RabbitMQConnectionTest extends TestCase
{
    public function test_close_is_safe_when_connection_is_not_initialized(): void
    {
        $connection = new RabbitMQConnection;
        $connection->close();

        $this->assertTrue(true);
    }

    public function test_close_closes_open_channel_and_connection_and_resets_state(): void
    {
        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('is_open')->willReturn(true);
        $channel->expects($this->once())->method('close');

        $stream = $this->createMock(AMQPStreamConnection::class);
        $stream->expects($this->once())->method('isConnected')->willReturn(true);
        $stream->expects($this->once())->method('close');

        $connection = new RabbitMQConnection;
        $this->setProtectedProperty($connection, 'channel', $channel);
        $this->setProtectedProperty($connection, 'connection', $stream);

        $connection->close();

        $this->assertNull($this->getProtectedProperty($connection, 'channel'));
        $this->assertNull($this->getProtectedProperty($connection, 'connection'));
    }

    private function setProtectedProperty(object $object, string $property, mixed $value): void
    {
        $ref = new ReflectionProperty($object, $property);
        $ref->setAccessible(true);
        $ref->setValue($object, $value);
    }

    private function getProtectedProperty(object $object, string $property): mixed
    {
        $ref = new ReflectionProperty($object, $property);
        $ref->setAccessible(true);

        return $ref->getValue($object);
    }
}

