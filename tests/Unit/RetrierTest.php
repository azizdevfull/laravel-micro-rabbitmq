<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Services\Retrier;
use Azizdev\MicroRabbit\Tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

class RetrierTest extends TestCase
{
    public function test_retry_returns_zero_when_failed_queue_is_empty(): void
    {
        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('queue_declare')->willReturn(['orders_failed', 0, 0]);
        $channel->expects($this->never())->method('basic_get');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $retrier = new Retrier($connection);

        $this->assertSame(0, $retrier->retry('orders'));
    }

    public function test_retry_moves_messages_back_to_main_queue_and_resets_retry_headers(): void
    {
        $first = new AMQPMessage('{"id":1}', [
            'expiration' => '1000',
            'application_headers' => new AMQPTable([
                'x-retry-count' => 2,
                'x-source' => 'dlq',
            ]),
        ]);
        $first->setDeliveryInfo(21, false, '', 'orders_failed');

        $second = new AMQPMessage('{"id":2}', [
            'application_headers' => new AMQPTable([
                'x-retry-count' => 5,
                'x-source' => 'dlq',
            ]),
        ]);
        $second->setDeliveryInfo(22, false, '', 'orders_failed');

        $published = [];

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('queue_declare')->willReturn(['orders_failed', 2, 0]);
        $channel->method('basic_get')->willReturnOnConsecutiveCalls($first, $second, null);
        $channel->expects($this->exactly(2))
            ->method('basic_publish')
            ->willReturnCallback(function (AMQPMessage $message, string $exchange, string $routingKey) use (&$published): void {
                $published[] = [$message, $exchange, $routingKey];
            });
        $channel->expects($this->exactly(2))->method('basic_ack');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $retrier = new Retrier($connection);
        $restored = $retrier->retry('orders');

        $this->assertSame(2, $restored);
        $this->assertCount(2, $published);

        foreach ($published as [$message, $exchange, $routingKey]) {
            $this->assertSame('', $exchange);
            $this->assertSame('orders', $routingKey);
            $this->assertFalse($message->has('expiration'));
            $headers = $message->has('application_headers')
                ? $message->get('application_headers')->getNativeData()
                : [];
            $this->assertArrayNotHasKey('x-retry-count', $headers);
            $this->assertSame('dlq', $headers['x-source'] ?? null);
        }
    }
}

