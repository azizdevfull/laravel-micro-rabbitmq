<?php

namespace Azizdev\MicroRabbit\Services;

use PhpAmqpLib\Message\AMQPMessage;

class Retrier
{
    public function __construct(protected RabbitMQConnection $connection)
    {
    }

    /**
     * O'lik xatlarni (DLX) asosiy navbatga qaytarish mantig'i
     *
     * @param string $targetQueue Asosiy navbat nomi
     * @return int Qaytarilgan xatlar soni
     */
    public function retry(string $targetQueue): int
    {
        $failedQueue = $targetQueue . '_failed';
        $channel = $this->connection->connect();

        // Vergullar bilan chalg'imaslik uchun aniq o'zgaruvchilarga olamiz!
        list($declaredQueue, $msgCount, $consumerCount) = $channel->queue_declare($failedQueue, false, true, false, false);

        if ($msgCount === 0) {
            return 0; // Haqiqatan ham xato xabarlar yo'q
        }

        $restoredCount = 0;

        // Xatlarni bittalab o'qib, qayta ishlash
        while ($msg = $channel->basic_get($failedQueue)) {

            $newMessage = new AMQPMessage($msg->body, [
                'content_type' => 'application/json',
                'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT
            ]);

            // Asosiy navbatga to'g'ridan-to'g'ri otish
            $channel->basic_publish($newMessage, '', $targetQueue);

            // Qabristondan xatni o'chirish (Ack)
            $channel->basic_ack($msg->getDeliveryTag());

            $restoredCount++;
        }

        return $restoredCount;
    }
}