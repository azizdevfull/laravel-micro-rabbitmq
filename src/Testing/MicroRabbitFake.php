<?php

namespace Azizdev\MicroRabbit\Testing;

use PHPUnit\Framework\Assert as PHPUnit;

class MicroRabbitFake
{
    /**
     * Tutilgan xabarlar ro'yxati
     */
    protected array $published = [];

    /**
     * Haqiqiy publish o'rnini bosuvchi metod (Qopqon)
     */
    public function publish(string $routingKey, array $payload, ?string $exchange = null): void
    {
        $this->published[] = [
            'routing_key' => $routingKey,
            'payload' => $payload,
            'exchange' => $exchange,
        ];
    }

    /**
     * Haqiqiy RPC (request) o'rnini bosuvchi metod
     */
    public function request(string $routingKey, array $payload, int $timeoutSeconds = 5)
    {
        $this->publish($routingKey, $payload);

        // Testlar qulamasligi uchun soxta (dummy) javob qaytaramiz
        return ['status' => 'fake_response', 'is_test' => true];
    }

    /**
     * Real publish confirmlarini kutish metodi fake muhitida no-op bo'ladi.
     */
    public function flushPendingConfirms(): void
    {
    }

    /**
     * 🛡 TEST ASSERTION: Xat rostdan ham jo'natilganini tekshirish
     */
    public function assertPublished(string $routingKey, $callback = null): void
    {
        $published = collect($this->published)->filter(function ($message) use ($routingKey) {
            return $message['routing_key'] === $routingKey;
        });

        PHPUnit::assertTrue(
            $published->count() > 0,
            "Kutilgan [{$routingKey}] xati RabbitMQ ga jo'natilmadi!"
        );

        // Agar dasturchi payload ichidagi datani ham tekshirmoqchi bo'lsa:
        if (is_callable($callback)) {
            $matched = $published->first(function ($message) use ($callback) {
                return $callback($message['payload']);
            });

            PHPUnit::assertTrue(
                ! is_null($matched),
                "[{$routingKey}] xati jo'natildi, lekin uning ichidagi ma'lumotlar (payload) kutilgandek emas."
            );
        }
    }

    /**
     * 🛡 TEST ASSERTION: Xat umuman jo'natilmaganligiga ishonch hosil qilish
     */
    public function assertNotPublished(string $routingKey): void
    {
        $published = collect($this->published)->filter(function ($message) use ($routingKey) {
            return $message['routing_key'] === $routingKey;
        });

        PHPUnit::assertTrue(
            $published->count() === 0,
            "Kutilmaganda [{$routingKey}] xati RabbitMQ ga jo'natilib yuborildi!"
        );
    }

    /**
     * Barcha tutilgan xatlarni tozalash (Keyingi test xalaqit qilmasligi uchun)
     */
    public function flush(): void
    {
        $this->published = [];
    }
}
