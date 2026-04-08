<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

class Retrier
{
    public function __construct(protected RabbitMQConnection $connection) {}

    /**
     * O'lik xatlarni (DLX) asosiy navbatga qaytarish mantig'i
     *
     * @param  string  $targetQueue  Asosiy navbat nomi
     * @return int Qaytarilgan xatlar soni
     */
    public function retry(string $targetQueue): int
    {
        $failedQueue = $targetQueue.'_failed';
        $channel = $this->connection->connect();

        try {
            // Vergullar bilan chalg'imaslik uchun aniq o'zgaruvchilarga olamiz!
            [$declaredQueue, $msgCount, $consumerCount] = $channel->queue_declare($failedQueue, false, true, false, false);

            if ($msgCount === 0) {
                return 0; // Haqiqatan ham xato xabarlar yo'q
            }

            $restoredCount = 0;

            // Xatlarni bittalab o'qib, qayta ishlash
            while ($msg = $channel->basic_get($failedQueue)) {
                $properties = $msg->get_properties();
                unset($properties['expiration']); // Eski TTL qayta yuborishda to'sqinlik qilmasin

                if (($properties['application_headers'] ?? null) instanceof AMQPTable) {
                    $headers = $properties['application_headers']->getNativeData();
                    unset($headers['x-retry-count']);
                    $properties['application_headers'] = new AMQPTable($headers);
                }

                $properties['delivery_mode'] = $properties['delivery_mode'] ?? AMQPMessage::DELIVERY_MODE_PERSISTENT;

                $newMessage = new AMQPMessage($msg->getBody(), $properties);

                // Asosiy navbatga to'g'ridan-to'g'ri otish
                $channel->basic_publish($newMessage, '', $targetQueue);

                // Qabristondan xatni o'chirish (Ack)
                $channel->basic_ack($msg->getDeliveryTag());

                $restoredCount++;
            }

            return $restoredCount;
        } finally {
            $this->connection->close();
        }
    }
}
