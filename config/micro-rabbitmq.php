<?php

return [
    'connection' => [
        'host' => env('MICRO_RABBITMQ_HOST', '127.0.0.1'),
        'port' => env('MICRO_RABBITMQ_PORT', 5672),
        'user' => env('MICRO_RABBITMQ_USER', 'guest'),
        'password' => env('MICRO_RABBITMQ_PASSWORD', 'guest'),
        'vhost' => env('MICRO_RABBITMQ_VHOST', '/'),
        'heartbeat' => env('MICRO_RABBITMQ_HEARTBEAT', 30),
    ],

    'exchange' => [
        'name' => env('MICRO_RABBITMQ_EXCHANGE', 'micro_events'),
        'type' => env('MICRO_RABBITMQ_EXCHANGE_TYPE', 'topic'),
    ],

    // TIZIMDAGI BARCHA QO'SHIMCHA IMKONIYATLARNI BOSHQARISH
    'features' => [
        'idempotency' => env('MICRO_RABBITMQ_IDEMPOTENCY', true), // Dublikat himoyasi
        'idempotency_ttl_seconds' => env('MICRO_RABBITMQ_IDEMPOTENCY_TTL', 86400),
        'idempotency_processing_ttl_seconds' => env('MICRO_RABBITMQ_IDEMPOTENCY_PROCESSING_TTL', 300),
        'publish_timeout_seconds' => env('MICRO_RABBITMQ_PUBLISH_TIMEOUT', 5),
        'tracing' => env('MICRO_RABBITMQ_TRACING', true),     // Trace ID zanjiri
        // 'outbox' => env('MICRO_RABBITMQ_OUTBOX', false),     // Xatni otib unutish
        'outbox' => [
            'enabled' => env('MICRO_RABBITMQ_OUTBOX', false),
            'max_attempts' => env('MICRO_RABBITMQ_OUTBOX_ATTEMPTS', 3), // <-- DINAMIK LIMIT
            'publish_timeout_seconds' => env('MICRO_RABBITMQ_OUTBOX_PUBLISH_TIMEOUT', 5),
        ],
    ],

    // Event handlerlarni qaysi papkalardan topishni belgilaydi
    'paths' => [
        base_path('app'),
    ],

    // DEFAULT RETRY (QAYTA URINISH) SOZLAMALARI
    'retry' => [
        'enabled' => env('MICRO_RABBITMQ_RETRY_ENABLED', true), // Global yoqish/o'chirish
        'max_attempts' => env('MICRO_RABBITMQ_MAX_ATTEMPTS', 3),     // Necha marta?
        'delay_ms' => env('MICRO_RABBITMQ_RETRY_DELAY', 10000),  // Necha soniya kutsin?
    ],
];
