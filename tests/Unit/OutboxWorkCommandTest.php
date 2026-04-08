<?php

namespace Azizdev\MicroRabbit\Tests\Unit;

use Azizdev\MicroRabbit\Console\Commands\OutboxWorkCommand;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Tests\TestCase;
use Illuminate\Support\Facades\DB;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\Attributes\AllowMockObjectsWithoutExpectations;
use ReflectionMethod;

#[AllowMockObjectsWithoutExpectations]
class OutboxWorkCommandTest extends TestCase
{
    public function test_relay_batch_sends_messages_and_deletes_rows(): void
    {
        DB::table('micro_outbox')->insert([
            'exchange' => 'micro_events',
            'routing_key' => 'orders.created',
            'payload' => json_encode(['id' => 'm1', 'event' => 'orders.created']),
            'attempts' => 0,
            'error_message' => null,
            'created_at' => now(),
            'updated_at' => now(),
        ]);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->expects($this->once())->method('confirm_select');
        $channel->expects($this->once())->method('exchange_declare')->with('micro_events', 'topic', false, true, false);
        $channel->expects($this->once())->method('set_nack_handler');
        $channel->expects($this->once())->method('set_return_listener');
        $channel->expects($this->once())->method('basic_publish')->with(
            $this->isInstanceOf(AMQPMessage::class),
            'micro_events',
            'orders.created',
            true
        );
        $channel->expects($this->once())->method('wait_for_pending_acks_returns')->with(5.0);

        $command = new OutboxWorkCommand;
        $results = $this->invokeRelayBatch($command, $channel, 3, 5.0, 'topic', 20);

        $this->assertCount(1, $results);
        $this->assertSame('sent', $results[0]['status']);
        $this->assertSame('orders.created', $results[0]['routing_key']);
        $this->assertSame('m1', $results[0]['message_id']);
        $this->assertSame(0, DB::table('micro_outbox')->count());
    }

    public function test_relay_batch_marks_message_as_blocked_after_max_attempts(): void
    {
        DB::table('micro_outbox')->insert([
            'exchange' => 'micro_events',
            'routing_key' => 'orders.created',
            'payload' => json_encode(['id' => 'm2', 'event' => 'orders.created']),
            'attempts' => 2,
            'error_message' => null,
            'created_at' => now(),
            'updated_at' => now(),
        ]);

        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('confirm_select');
        $channel->method('exchange_declare');
        $channel->method('set_nack_handler');
        $channel->method('set_return_listener');
        $channel->method('basic_publish');
        $channel->method('wait_for_pending_acks_returns')
            ->willThrowException(new AMQPTimeoutException('timeout'));

        $command = new OutboxWorkCommand;
        $results = $this->invokeRelayBatch($command, $channel, 3, 0.01, 'topic', 20);

        $this->assertCount(1, $results);
        $this->assertSame('blocked', $results[0]['status']);
        $this->assertSame(3, $results[0]['attempts']);

        $row = DB::table('micro_outbox')->first();
        $this->assertNotNull($row);
        $this->assertSame(3, (int) $row->attempts);
        $this->assertStringContainsString('timeout', (string) $row->error_message);
    }

    public function test_report_outbox_health_updates_gauges_and_alerts(): void
    {
        DB::table('micro_outbox')->insert([
            [
                'exchange' => 'micro_events',
                'routing_key' => 'a',
                'payload' => json_encode(['id' => 'a']),
                'attempts' => 0,
                'error_message' => null,
                'created_at' => now(),
                'updated_at' => now(),
            ],
            [
                'exchange' => 'micro_events',
                'routing_key' => 'b',
                'payload' => json_encode(['id' => 'b']),
                'attempts' => 4,
                'error_message' => 'x',
                'created_at' => now(),
                'updated_at' => now(),
            ],
        ]);

        $metrics = $this->createMock(Metrics::class);
        $metrics->expects($this->exactly(2))
            ->method('gauge')
            ->willReturnMap([
                ['outbox_backlog', 1, [], 1],
                ['outbox_blocked', 1, [], 1],
            ]);
        $metrics->expects($this->exactly(2))
            ->method('increment')
            ->withAnyParameters();

        $command = new class extends OutboxWorkCommand
        {
            public function warn($string, $verbosity = null): void
            {
            }
        };
        $this->invokeReportOutboxHealth($command, $metrics, 3, 1, 1, 1);
    }

    private function invokeRelayBatch(
        OutboxWorkCommand $command,
        AMQPChannel $channel,
        int $maxAttempts,
        float $publishTimeout,
        string $exchangeType,
        int $batchSize
    ): array {
        $method = new ReflectionMethod(OutboxWorkCommand::class, 'relayBatch');
        $method->setAccessible(true);

        /** @var array<int, array<string, mixed>> $results */
        $results = $method->invoke($command, $channel, $maxAttempts, $publishTimeout, $exchangeType, $batchSize);

        return $results;
    }

    private function invokeReportOutboxHealth(
        OutboxWorkCommand $command,
        Metrics $metrics,
        int $maxAttempts,
        int $healthInterval,
        int $backlogThreshold,
        int $blockedThreshold
    ): void {
        $method = new ReflectionMethod(OutboxWorkCommand::class, 'reportOutboxHealth');
        $method->setAccessible(true);
        $method->invoke($command, $metrics, $maxAttempts, $healthInterval, $backlogThreshold, $blockedThreshold);
    }
}
