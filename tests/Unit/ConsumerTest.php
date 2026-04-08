<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Services\Consumer;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Services\RetryStrategy;
use Azizdev\MicroRabbit\Tests\Fixtures\FailingHandler;
use Azizdev\MicroRabbit\Tests\Fixtures\FastHandler;
use Azizdev\MicroRabbit\Tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\Attributes\AllowMockObjectsWithoutExpectations;
use ReflectionProperty;

#[AllowMockObjectsWithoutExpectations]
class ConsumerTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        FastHandler::$received = [];
        config()->set('micro-rabbitmq.features.idempotency', false);
        config()->set('micro-rabbitmq.features.tracing', false);
    }

    public function test_consume_processes_message_with_payload_event_fallback(): void
    {
        $this->writeEventsCache([
            [
                'routing_key' => 'bench.fast',
                'exchange' => 'micro_events',
                'queue' => 'bench_main',
                'class' => FastHandler::class,
                'config' => [
                    'maxRetries' => 3,
                    'retryDelay' => 1000,
                    'isRetryEnabled' => true,
                    'hasRules' => false,
                ],
            ],
        ]);

        $retry = $this->createMock(RetryStrategy::class);
        $metrics = $this->createMock(Metrics::class);
        $channel = $this->createMock(AMQPChannel::class);

        $channel->expects($this->once())->method('basic_ack')->with(11, false);
        $channel->expects($this->once())->method('basic_qos');
        $channel->expects($this->atLeastOnce())->method('exchange_declare');
        $channel->expects($this->atLeastOnce())->method('queue_declare');
        $channel->expects($this->atLeastOnce())->method('queue_bind');

        $consumeCallback = null;
        $channel->method('basic_consume')->willReturnCallback(function (
            string $queue,
            string $consumerTag,
            bool $noLocal,
            bool $noAck,
            bool $exclusive,
            bool $nowait,
            callable $callback
        ) use (&$consumeCallback): void {
            $consumeCallback = $callback;
        });

        $channel->method('is_consuming')->willReturn(true);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $consumer = new Consumer($connection, $retry, $metrics);
        $channel->method('wait')->willReturnCallback(function () use (&$consumeCallback, $channel, $consumer): void {
            $message = $this->makeIncomingMessage([
                'event' => 'bench.fast',
                'data' => ['id' => 101],
            ], 'bench_main', $channel, 11);

            if (is_callable($consumeCallback)) {
                $consumeCallback($message);
            }

            $this->stopConsumerLoop($consumer);
        });

        $consumer->consume('bench_main');

        $this->assertCount(1, FastHandler::$received);
        $this->assertSame(101, FastHandler::$received[0]['id'] ?? null);
    }

    public function test_consume_sends_unknown_route_to_dlq_and_records_metric(): void
    {
        $this->writeEventsCache([
            [
                'routing_key' => 'bench.fast',
                'exchange' => 'micro_events',
                'queue' => 'bench_main',
                'class' => FastHandler::class,
                'config' => [
                    'maxRetries' => 3,
                    'retryDelay' => 1000,
                    'isRetryEnabled' => true,
                    'hasRules' => false,
                ],
            ],
        ]);

        $retry = $this->createMock(RetryStrategy::class);
        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('dlq_sent', 1, ['routing_key' => 'bench.unknown', 'queue' => 'bench_main']);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('basic_nack')->with(12, false, false);

        $consumeCallback = null;
        $channel->method('basic_consume')->willReturnCallback(function (
            string $queue,
            string $consumerTag,
            bool $noLocal,
            bool $noAck,
            bool $exclusive,
            bool $nowait,
            callable $callback
        ) use (&$consumeCallback): void {
            $consumeCallback = $callback;
        });

        $channel->method('is_consuming')->willReturn(true);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $consumer = new Consumer($connection, $retry, $metrics);
        $channel->method('wait')->willReturnCallback(function () use (&$consumeCallback, $channel, $consumer): void {
            $message = $this->makeIncomingMessage([
                'event' => 'bench.unknown',
                'data' => ['id' => 1],
            ], 'bench.unknown', $channel, 12);

            if (is_callable($consumeCallback)) {
                $consumeCallback($message);
            }

            $this->stopConsumerLoop($consumer);
        });

        $consumer->consume('bench_main');
    }

    public function test_consume_schedules_retry_when_handler_fails_and_strategy_allows(): void
    {
        $this->writeEventsCache([
            [
                'routing_key' => 'bench.fast',
                'exchange' => 'micro_events',
                'queue' => 'bench_main',
                'class' => FailingHandler::class,
                'config' => [
                    'maxRetries' => 3,
                    'retryDelay' => 1000,
                    'isRetryEnabled' => true,
                    'hasRules' => false,
                ],
            ],
        ]);

        $retry = $this->createMock(RetryStrategy::class);
        $retry->expects($this->once())->method('shouldRetry')->willReturn(true);
        $retry->expects($this->once())->method('nextDelayMs')->with(0, 1000)->willReturn(1500);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('retry_scheduled', 1, ['routing_key' => 'bench.fast', 'queue' => 'bench_main']);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('basic_ack')->with(13, false);
        $channel->expects($this->once())
            ->method('basic_publish')
            ->with(
                $this->isInstanceOf(AMQPMessage::class),
                '',
                'bench_main_delayed'
            );

        $consumeCallback = null;
        $channel->method('basic_consume')->willReturnCallback(function (
            string $queue,
            string $consumerTag,
            bool $noLocal,
            bool $noAck,
            bool $exclusive,
            bool $nowait,
            callable $callback
        ) use (&$consumeCallback): void {
            $consumeCallback = $callback;
        });

        $channel->method('is_consuming')->willReturn(true);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $consumer = new Consumer($connection, $retry, $metrics);
        $channel->method('wait')->willReturnCallback(function () use (&$consumeCallback, $channel, $consumer): void {
            $message = $this->makeIncomingMessage([
                'event' => 'bench.fast',
                'data' => ['id' => 88],
            ], 'bench.fast', $channel, 13);

            if (is_callable($consumeCallback)) {
                $consumeCallback($message);
            }

            $this->stopConsumerLoop($consumer);
        });

        $consumer->consume('bench_main');
    }

    public function test_consume_sends_to_dlq_when_handler_fails_and_retry_is_rejected(): void
    {
        $this->writeEventsCache([
            [
                'routing_key' => 'bench.fast',
                'exchange' => 'micro_events',
                'queue' => 'bench_main',
                'class' => FailingHandler::class,
                'config' => [
                    'maxRetries' => 1,
                    'retryDelay' => 1000,
                    'isRetryEnabled' => true,
                    'hasRules' => false,
                ],
            ],
        ]);

        $retry = $this->createMock(RetryStrategy::class);
        $retry->expects($this->once())->method('shouldRetry')->willReturn(false);
        $retry->expects($this->once())->method('noRetryReason')->willReturn('Limit tugadi');

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->once())
            ->method('increment')
            ->with('dlq_sent', 1, ['routing_key' => 'bench.fast', 'queue' => 'bench_main']);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('basic_nack')->with(14, false, false);

        $consumeCallback = null;
        $channel->method('basic_consume')->willReturnCallback(function (
            string $queue,
            string $consumerTag,
            bool $noLocal,
            bool $noAck,
            bool $exclusive,
            bool $nowait,
            callable $callback
        ) use (&$consumeCallback): void {
            $consumeCallback = $callback;
        });

        $channel->method('is_consuming')->willReturn(true);

        $connection = $this->createMock(RabbitMQConnection::class);
        $connection->method('connect')->willReturn($channel);
        $connection->expects($this->once())->method('close');

        $consumer = new Consumer($connection, $retry, $metrics);
        $channel->method('wait')->willReturnCallback(function () use (&$consumeCallback, $channel, $consumer): void {
            $message = $this->makeIncomingMessage([
                'event' => 'bench.fast',
                'data' => ['id' => 77],
            ], 'bench.fast', $channel, 14);

            if (is_callable($consumeCallback)) {
                $consumeCallback($message);
            }

            $this->stopConsumerLoop($consumer);
        });

        $consumer->consume('bench_main');
    }

    private function stopConsumerLoop(Consumer $consumer): void
    {
        $property = new ReflectionProperty($consumer, 'isConsuming');
        $property->setAccessible(true);
        $property->setValue($consumer, false);
    }
}
