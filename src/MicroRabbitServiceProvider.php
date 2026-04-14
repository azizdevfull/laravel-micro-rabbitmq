<?php

namespace Azizdev\MicroRabbit;

use Azizdev\MicroRabbit\Console\CacheEventsCommand;
use Azizdev\MicroRabbit\Console\Commands\OutboxWorkCommand;
use Azizdev\MicroRabbit\Console\ConsumeCommand;
use Azizdev\MicroRabbit\Console\HealthCommand;
use Azizdev\MicroRabbit\Console\RetryCommand;
use Azizdev\MicroRabbit\Services\CircuitBreaker;
use Azizdev\MicroRabbit\Services\Metrics;
use Azizdev\MicroRabbit\Services\Publisher;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Azizdev\MicroRabbit\Services\RetryStrategy;
use Illuminate\Support\ServiceProvider;

class MicroRabbitServiceProvider extends ServiceProvider
{
    /**
     * Paket klasslarini Laravel xotirasiga (Container) ro'yxatdan o'tkazish
     */
    public function register(): void
    {
        // Config faylni ulash
        $this->mergeConfigFrom(
            __DIR__.'/../config/micro-rabbitmq.php',
            'micro-rabbitmq'
        );

        // RabbitMQConnection'ni Singleton qilib ro'yxatdan o'tkazish (faqat bitta ulanish ochilishi uchun)
        $this->app->singleton(RabbitMQConnection::class, function ($app) {
            return new RabbitMQConnection;
        });
        $this->app->singleton(Metrics::class, function ($app) {
            return new Metrics;
        });
        $this->app->singleton(RetryStrategy::class, function ($app) {
            return new RetryStrategy;
        });
        $this->app->singleton(CircuitBreaker::class, function ($app) {
            return new CircuitBreaker($app->make(Metrics::class));
        });

        // Publisher'ni Facade uchun ulash
        $this->app->singleton('micro-rabbit', function ($app) {
            return new Publisher(
                $app->make(RabbitMQConnection::class),
                $app->make(Metrics::class),
                $app->make(CircuitBreaker::class)
            );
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
                __DIR__.'/../database/migrations/create_micro_outbox_table.php.stub' => database_path('migrations/'.date('Y_m_d_His', time()).'_create_micro_outbox_table.php'),
            ], 'micro-rabbit-migrations');
            $this->publishes([
                __DIR__.'/../config/micro-rabbitmq.php' => config_path('micro-rabbitmq.php'),
            ], 'micro-rabbitmq-config');
            // Backward compatibility: eski docsdagi tag bilan ham publish ishlasin
            $this->publishes([
                __DIR__.'/../config/micro-rabbitmq.php' => config_path('micro-rabbitmq.php'),
            ], 'micro-rabbit-config');

        }
        if ($this->app->runningInConsole()) {
            $this->commands([
                CacheEventsCommand::class,
                ConsumeCommand::class,
                RetryCommand::class,
                OutboxWorkCommand::class,
                HealthCommand::class,
            ]);
        }
    }
}
