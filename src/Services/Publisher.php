<?php

namespace Azizdev\MicroRabbit\Services;

use Azizdev\MicroRabbit\Models\MicroOutbox;
use Illuminate\Support\Facades\Context;
use Illuminate\Support\Str;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;

class Publisher
{
    /** @var array<int, true> */
    private array $confirmReadyChannels = [];

    public function __construct(
        protected RabbitMQConnection $connection,
        protected Metrics $metrics
    ) {}

    /**
     * Odatdagi "Xatni otib unutish" (Asinxron Pub/Sub)
     */
    public function publish(string $routingKey, array $payload, ?string $exchange = null): void
    {
        $targetExchange = $exchange ?? config('micro-rabbitmq.exchange.name');

        $traceId = Context::get('trace_id') ?? (string) Str::uuid();
        Context::add('trace_id', $traceId);

        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'trace_id' => $traceId,
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        // === 🛡 OUTBOX PATTERN: XATNI BAZAGA YOZAMIZ VA TO'XTATAMIZ ===
        if (config('micro-rabbitmq.features.outbox.enabled', false)) {
            MicroOutbox::create([
                'exchange' => $targetExchange,
                'routing_key' => $routingKey,
                'payload' => json_decode($messageBody, true),
            ]);

            return; // 🛑 Baza bilan ish bitdi. RabbitMQ ga shu joyda otmaymiz!
        }

        // --- NORMAL PUBLISH (Agar outbox o'chiq bo'lsa) ---
        $channel = $this->connection->connect();
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');
        $publishTimeout = (float) config('micro-rabbitmq.features.publish_timeout_seconds', 5.0);

        $this->ensureConfirmMode($channel);
        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);

        $publishError = null;
        $channel->set_nack_handler(function (AMQPMessage $nackedMessage) use (&$publishError): void {
            $publishError = 'Broker NACK qaytardi';
        });
        $channel->set_return_listener(function (int $replyCode, string $replyText, string $exchangeName, string $returnedRoutingKey, AMQPMessage $returnedMessage) use (&$publishError): void {
            $publishError = "Broker return qildi: code={$replyCode}, text={$replyText}, exchange={$exchangeName}, routing_key={$returnedRoutingKey}";
        });

        $message = new AMQPMessage($messageBody, [
            'content_type' => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
        ]);

        $channel->basic_publish($message, $targetExchange, $routingKey, true);

        try {
            $channel->wait_for_pending_acks_returns($publishTimeout);
        } catch (AMQPTimeoutException $e) {
            $this->metrics->increment('publish_timeout', 1, ['routing_key' => $routingKey]);
            throw new \RuntimeException("MicroRabbit Publish Timeout: [{$routingKey}] xabari {$publishTimeout} soniyada broker tomonidan tasdiqlanmadi.", 0, $e);
        }

        if ($publishError !== null) {
            $this->metrics->increment('publish_error', 1, ['routing_key' => $routingKey]);
            throw new \RuntimeException("MicroRabbit Publish Error: {$publishError}");
        }

        $this->metrics->increment('publish_success', 1, ['routing_key' => $routingKey]);
    }

    /**
     * RPC: Xat jo'natib, boshqa servisdan darhol javob kutish (Sinxron)
     *
     * * @param string $routingKey Xabar yuboriladigan manzil
     * @param  array  $payload  Yuboriladigan ma'lumot
     * @param  string|null  $exchange  Qaysi Exchange ga
     * @param  int  $timeout  Necha soniya javob kutish kerak? (Default: 5 soniya)
     * @return mixed Qaytarilgan javob
     */
    public function request(string $routingKey, array $payload, int $timeoutSeconds = 5)
    {
        $channel = $this->connection->connect();

        $response = null;
        $returnedMessage = null;
        $correlationId = (string) Str::uuid();
        $consumerTag = null;

        // 1. Vaqtinchalik navbat (Reply Queue) ochamiz
        [$replyQueue] = $channel->queue_declare('', false, false, true, true);

        // 2. Javob kelganda ishlaydigan mantiq
        $callback = function (AMQPMessage $msg) use (&$response, $correlationId) {
            if ($msg->get('correlation_id') === $correlationId) {
                $response = json_decode($msg->getBody(), true);
            }
        };

        $consumerTag = $channel->basic_consume($replyQueue, '', false, true, false, false, $callback);

        // 3. Xatni jo'natamiz
        $targetExchange = config('micro-rabbitmq.exchange.name', 'micro_events');
        $exchangeType = config('micro-rabbitmq.exchange.type', 'topic');
        $channel->exchange_declare($targetExchange, $exchangeType, false, true, false);

        $channel->set_return_listener(function (int $replyCode, string $replyText, string $exchange, string $returnedRoutingKey, AMQPMessage $message) use (&$returnedMessage) {
            $returnedMessage = "Broker return qildi: code={$replyCode}, text={$replyText}, exchange={$exchange}, routing_key={$returnedRoutingKey}";
        });

        // Tracing ID ni qo'shamiz (boyagi zanjir uchun)
        $traceId = Context::get('trace_id') ?? (string) Str::uuid();
        Context::add('trace_id', $traceId);

        $messageBody = json_encode([
            'id' => (string) Str::uuid(),
            'trace_id' => $traceId,
            'event' => $routingKey,
            'data' => $payload,
            'timestamp' => now()->toIso8601String(),
        ]);

        $msg = new AMQPMessage($messageBody, [
            'correlation_id' => $correlationId,
            'reply_to' => $replyQueue,
            'content_type' => 'application/json',
        ]);

        $channel->basic_publish($msg, $targetExchange, $routingKey, true);

        try {
            // 4. 🛡 QAT'IY KUTISH (TIMEOUT) MANTIG'I
            while ($response === null) {
                if ($returnedMessage !== null) {
                    $this->metrics->increment('rpc_routing_error', 1, ['routing_key' => $routingKey]);
                    throw new \RuntimeException("MicroRabbit RPC Routing Error: {$returnedMessage}");
                }

                // Javobni kutamiz. Agar $timeoutSeconds ichida kelmasa Exception otadi!
                $channel->wait(null, false, $timeoutSeconds);
            }
        } catch (AMQPTimeoutException $e) {
            // Yashirin xatolikni dasturchi tushunadigan ochiq xatolikka aylantiramiz
            $this->metrics->increment('rpc_timeout', 1, ['routing_key' => $routingKey]);
            throw new \Exception("MicroRabbit RPC Timeout: [{$routingKey}] xizmatidan {$timeoutSeconds} soniya ichida javob kelmadi. Servis o'chgan yoki o'ta sekin ishlayapti.");
        } finally {
            if ($consumerTag !== null) {
                try {
                    $channel->basic_cancel($consumerTag);
                } catch (\Throwable) {
                }
            }

            try {
                $channel->queue_delete($replyQueue);
            } catch (\Throwable) {
            }
        }

        $this->metrics->increment('rpc_success', 1, ['routing_key' => $routingKey]);

        return $response['data'] ?? null;
    }

    private function ensureConfirmMode(AMQPChannel $channel): void
    {
        $channelId = spl_object_id($channel);
        if (isset($this->confirmReadyChannels[$channelId])) {
            return;
        }

        $channel->confirm_select();
        $this->confirmReadyChannels[$channelId] = true;
    }
}
