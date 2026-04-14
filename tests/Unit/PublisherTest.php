<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Azizdev\MicroRabbit\Services\CircuitBreaker;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\Publisher;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\Attributes\AllowMockObjectsWithoutExpectations;
use RuntimeException;

#[AllowMockObjectsWithoutExpectations]
class PublisherTest extends TestCase
{
    public function test_publish_writes_to_outbox_when_enabled(): void
    {
        config()->set('micro-rabbitmq.features.outbox.enabled', true);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->expects($this->never())->method('connect');
        $metrics = $this->createMock(Metrics::class);

        $publisher = new Publisher($connection, $metrics);
        $publisher->publish('orders.created', ['id' => 15], 'micro_events');

        $this->assertSame(1, MicroOutbox::count());
        $row = MicroOutbox::firstOrFail();
        $this->assertSame('micro_events', $row->exchange);
        $this->assertSame('orders.created', $row->routing_key);
        $this->assertSame('orders.created', $row->payload['event'] ?? null);
        $this->assertSame(15, $row->payload['data']['id'] ?? null);
    }

    public function test_publish_and_flush_confirm_success_increments_metric(): void
    {
        config()->set('micro-rabbitmq.features.outbox.enabled', false);
        config()->set('micro-rabbitmq.features.publish_confirm_batch_size', 100);
        config()->set('micro-rabbitmq.features.publish_confirm_max_wait_ms', 999999);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('confirm_select');
        $channel->expects($this->once())->method('exchange_declare');
        $channel->expects($this->once())->method('set_nack_handler');
        $channel->expects($this->once())->method('set_return_listener');
        $channel->expects($this->once())->method('basic_publish');
        $channel->expects($this->once())->method('wait_for_pending_acks_returns');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('publish_success', 1, ['routing_key' => 'orders.created']);

        $publisher = new Publisher($connection, $metrics);
        $publisher->publish('orders.created', ['id' => 1]);
        $publisher->flushPendingConfirms();
    }

    public function test_publish_throws_timeout_when_confirm_wait_expires(): void
    {
        config()->set('micro-rabbitmq.features.outbox.enabled', false);
        config()->set('micro-rabbitmq.features.publish_confirm_batch_size', 1);
        config()->set('micro-rabbitmq.features.publish_timeout_seconds', 0.01);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('confirm_select');
        $channel->method('exchange_declare');
        $channel->method('set_nack_handler');
        $channel->method('set_return_listener');
        $channel->method('basic_publish');
        $channel->method('wait_for_pending_acks_returns')
            ->willThrowException(new AMQPTimeoutException('timeout'));

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('publish_timeout', 1, ['routing_key' => 'orders.created']);

        $publisher = new Publisher($connection, $metrics);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('MicroRabbit Publish Timeout');
        $publisher->publish('orders.created', ['id' => 2]);
    }

    public function test_publish_throws_error_when_broker_nacks_message(): void
    {
        config()->set('micro-rabbitmq.features.outbox.enabled', false);
        config()->set('micro-rabbitmq.features.publish_confirm_batch_size', 1);

        $nackHandler = null;

        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('confirm_select');
        $channel->method('exchange_declare');
        $channel->method('set_nack_handler')->willReturnCallback(function ($callback) use (&$nackHandler): void {
            $nackHandler = $callback;
        });
        $channel->method('set_return_listener');
        $channel->method('basic_publish');
        $channel->method('wait_for_pending_acks_returns')->willReturnCallback(function () use (&$nackHandler): void {
            if (is_callable($nackHandler)) {
                $nackHandler(new AMQPMessage('{"fail":true}'));
            }
        });

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('publish_error', 1, ['routing_key' => 'payments.failed']);

        $publisher = new Publisher($connection, $metrics);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('MicroRabbit Publish Error');
        $publisher->publish('payments.failed', ['id' => 99]);
    }

    public function test_request_returns_rpc_data_when_response_arrives(): void
    {
        $consumerCallback = null;
        $sentCorrelationId = null;

        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('queue_declare')->willReturn(['amq.gen-test', 0, 0]);
        $channel->method('basic_consume')->willReturnCallback(function (
            string $queue,
            string $consumerTag,
            bool $noLocal,
            bool $noAck,
            bool $exclusive,
            bool $nowait,
            callable $callback
        ) use (&$consumerCallback): string {
            $consumerCallback = $callback;

            return 'ctag-test';
        });
        $channel->method('exchange_declare');
        $channel->method('set_return_listener');
        $channel->method('basic_publish')->willReturnCallback(function (AMQPMessage $message) use (&$sentCorrelationId): void {
            $sentCorrelationId = $message->get('correlation_id');
        });
        $channel->method('wait')->willReturnCallback(function () use (&$consumerCallback, &$sentCorrelationId): void {
            if (is_callable($consumerCallback)) {
                $response = new AMQPMessage(json_encode(['data' => ['ok' => true]]), [
                    'correlation_id' => $sentCorrelationId,
                ]);
                $consumerCallback($response);
            }
        });
        $channel->method('basic_cancel');
        $channel->method('queue_delete');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())->method('increment')->with('rpc_success', 1, ['routing_key' => 'bench.rpc']);

        $publisher = new Publisher($connection, $metrics);
        $result = $publisher->request('bench.rpc', ['n' => 1], 2);

        $this->assertSame(['ok' => true], $result);
    }

    public function test_request_throws_timeout_when_response_does_not_arrive(): void
    {
        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('queue_declare')->willReturn(['amq.gen-timeout', 0, 0]);
        $channel->method('basic_consume')->willReturn('ctag-timeout');
        $channel->method('exchange_declare');
        $channel->method('set_return_listener');
        $channel->method('basic_publish');
        $channel->method('wait')->willThrowException(new AMQPTimeoutException('timeout'));
        $channel->method('basic_cancel');
        $channel->method('queue_delete');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())->method('increment')->with('rpc_timeout', 1, ['routing_key' => 'bench.rpc']);

        $publisher = new Publisher($connection, $metrics);

        $this->expectException(\Exception::class);
        $this->expectExceptionMessage('MicroRabbit RPC Timeout');
        $publisher->request('bench.rpc', ['n' => 2], 1);
    }

    public function test_request_rejected_when_circuit_breaker_is_open(): void
    {
        config()->set('micro-rabbitmq.circuit_breaker.enabled', true);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->expects($this->never())->method('connect');

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('circuit_breaker_rejected', 1, ['routing_key' => 'get.user']);

        $circuitBreaker = $this->createMock(CircuitBreaker::class);
        $circuitBreaker->method('isAvailable')->with('get.user')->willReturn(false);

        $publisher = new Publisher($connection, $metrics, $circuitBreaker);

        $this->expectException(\RuntimeException::class);
        $this->expectExceptionMessage('MicroRabbit Circuit Breaker');
        $publisher->request('get.user', ['id' => 1]);
    }

    public function test_request_records_success_on_circuit_breaker(): void
    {
        $consumerCallback = null;
        $sentCorrelationId = null;

        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('queue_declare')->willReturn(['amq.gen-cb', 0, 0]);
        $channel->method('basic_consume')->willReturnCallback(function (
            string $queue, string $tag, bool $noLocal, bool $noAck,
            bool $exclusive, bool $nowait, callable $callback
        ) use (&$consumerCallback): string {
            $consumerCallback = $callback;

            return 'ctag-cb';
        });
        $channel->method('exchange_declare');
        $channel->method('set_return_listener');
        $channel->method('basic_publish')->willReturnCallback(function (AMQPMessage $message) use (&$sentCorrelationId): void {
            $sentCorrelationId = $message->get('correlation_id');
        });
        $channel->method('wait')->willReturnCallback(function () use (&$consumerCallback, &$sentCorrelationId): void {
            if (is_callable($consumerCallback)) {
                $response = new AMQPMessage(json_encode(['data' => ['cb' => 'ok']]), [
                    'correlation_id' => $sentCorrelationId,
                ]);
                $consumerCallback($response);
            }
        });
        $channel->method('basic_cancel');
        $channel->method('queue_delete');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->method('increment');

        $circuitBreaker = $this->createMock(CircuitBreaker::class);
        $circuitBreaker->method('isAvailable')->willReturn(true);
        $circuitBreaker->expects($this->once())->method('recordSuccess')->with('get.user');
        $circuitBreaker->expects($this->never())->method('recordFailure');

        $publisher = new Publisher($connection, $metrics, $circuitBreaker);
        $result = $publisher->request('get.user', ['id' => 1]);

        $this->assertSame(['cb' => 'ok'], $result);
    }

    public function test_request_records_failure_on_circuit_breaker_when_timeout(): void
    {
        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('queue_declare')->willReturn(['amq.gen-cb-fail', 0, 0]);
        $channel->method('basic_consume')->willReturn('ctag-cb-fail');
        $channel->method('exchange_declare');
        $channel->method('set_return_listener');
        $channel->method('basic_publish');
        $channel->method('wait')->willThrowException(new AMQPTimeoutException('timeout'));
        $channel->method('basic_cancel');
        $channel->method('queue_delete');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->method('increment');

        $circuitBreaker = $this->createMock(CircuitBreaker::class);
        $circuitBreaker->method('isAvailable')->willReturn(true);
        $circuitBreaker->expects($this->once())->method('recordFailure')->with('get.user');
        $circuitBreaker->expects($this->never())->method('recordSuccess');

        $publisher = new Publisher($connection, $metrics, $circuitBreaker);

        $this->expectException(\Exception::class);
        $this->expectExceptionMessage('MicroRabbit RPC Timeout');
        $publisher->request('get.user', ['id' => 1]);
    }

    public function test_request_throws_routing_error_when_broker_returns_message(): void
    {
        $returnListener = null;

        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('queue_declare')->willReturn(['amq.gen-noroute', 0, 0]);
        $channel->method('basic_consume')->willReturn('ctag-noroute');
        $channel->method('exchange_declare');
        $channel->method('set_return_listener')->willReturnCallback(function ($callback) use (&$returnListener): void {
            $returnListener = $callback;
        });
        $channel->method('basic_publish')->willReturnCallback(function () use (&$returnListener): void {
            if (is_callable($returnListener)) {
                $returnListener(312, 'NO_ROUTE', 'micro_events', 'bench.rpc', new AMQPMessage('{"x":1}'));
            }
        });
        $channel->expects($this->never())->method('wait');
        $channel->method('basic_cancel');
        $channel->method('queue_delete');

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())->method('increment')->with('rpc_routing_error', 1, ['routing_key' => 'bench.rpc']);

        $publisher = new Publisher($connection, $metrics);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('MicroRabbit RPC Routing Error');
        $publisher->request('bench.rpc', ['n' => 3], 2);
    }
}
