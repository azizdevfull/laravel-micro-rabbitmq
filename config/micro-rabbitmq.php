<?php

return [
    'connection' => [
        'host' => env('MICRO_RABBITMQ_HOST', '127.0.0.1'),
        'port' => env('MICRO_RABBITMQ_PORT', 5672),
        'user' => env('MICRO_RABBITMQ_USER', 'guest'),
        'password' => env('MICRO_RABBITMQ_PASSWORD', 'guest'),
        'vhost' => env('MICRO_RABBITMQ_VHOST', '/'),
    ],

    'exchange' => [
        'name' => env('MICRO_RABBITMQ_EXCHANGE', 'micro_events'),
        'type' => 'topic', // Topic arxitekturasi mikroservislar uchun Best Practice
    ],
];  