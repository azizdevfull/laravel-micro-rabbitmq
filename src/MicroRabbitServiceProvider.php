<?php

namespace Azizdev\MicroRabbit;

use Illuminate\Support\ServiceProvider;
use Azizdev\MicroRabbit\Services\Publisher;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;

class MicroRabbitServiceProvider extends ServiceProvider
{
    /**
     * Paket klasslarini Laravel xotirasiga (Container) ro'yxatdan o'tkazish
     */
    public function register(): void
    {
        // Config faylni ulash
        $this->mergeConfigFrom(
            __DIR__ . '/../config/micro-rabbitmq.php',
            'micro-rabbitmq'
        );

        // RabbitMQConnection'ni Singleton qilib ro'yxatdan o'tkazish (faqat bitta ulanish ochilishi uchun)
        $this->app->singleton(RabbitMQConnection::class, function ($app) {
            return new RabbitMQConnection();
        });

        // Publisher'ni Facade uchun ulash
        $this->app->singleton('micro-rabbit', function ($app) {
            return new Publisher($app->make(RabbitMQConnection::class));
        });
    }

    /**
     * Paket ishga tushganda qilinadigan ishlar
     */
    public function boot(): void
    {
        // Dasturchi "php artisan vendor:publish" qilganda config faylini uning loyihasiga ko'chirib berish
        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__ . '/../config/micro-rabbitmq.php' => config_path('micro-rabbitmq.php'),
            ], 'micro-rabbitmq-config');

        }
        if ($this->app->runningInConsole()) {
            $this->commands([
                \Azizdev\MicroRabbit\Console\CacheEventsCommand::class,
                \Azizdev\MicroRabbit\Console\ConsumeCommand::class,
                \Azizdev\MicroRabbit\Console\RetryCommand::class,
            ]);
        }
    }
}