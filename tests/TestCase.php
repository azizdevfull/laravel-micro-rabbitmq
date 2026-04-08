<?php

namespace Azizdev\MicroRabbit\Tests;

use Azizdev\MicroRabbit\MicroRabbitServiceProvider;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\File;
use Illuminate\Support\Facades\Schema;
use Orchestra\Testbench\TestCase as Orchestra;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Channel\AMQPChannel;

abstract class TestCase extends Orchestra
{
    protected function getEnvironmentSetUp($app): void
    {
        $app['config']->set('database.default', 'testing');
        $app['config']->set('database.connections.testing', [
            'driver' => 'sqlite',
            'database' => ':memory:',
            'prefix' => '',
        ]);

        $app['config']->set('cache.default', 'array');
        $app['config']->set('micro-rabbitmq.monitoring.enabled', true);
    }

    protected function setUp(): void
    {
        parent::setUp();

        $this->prepareOutboxTable();
        $this->prepareBootstrapCacheDirectory();
        Cache::flush();
    }

    protected function tearDown(): void
    {
        $cacheFile = $this->eventsCachePath();
        if (File::exists($cacheFile)) {
            File::delete($cacheFile);
        }

        parent::tearDown();
    }

    protected function getPackageProviders($app): array
    {
        return [
            MicroRabbitServiceProvider::class,
        ];
    }

    protected function eventsCachePath(): string
    {
        return $this->app->basePath('bootstrap/cache/micro-events.php');
    }

    /**
     * @param  array<int, array<string, mixed>>  $events
     */
    protected function writeEventsCache(array $events): void
    {
        $path = $this->eventsCachePath();
        File::ensureDirectoryExists(dirname($path));
        File::put($path, "<?php\n\nreturn ".var_export($events, true).";\n");
    }

    protected function makeIncomingMessage(array $payload, string $routingKey, AMQPChannel $channel, int $deliveryTag = 1): AMQPMessage
    {
        $message = new AMQPMessage(json_encode($payload));
        $message->setChannel($channel);
        $message->setDeliveryInfo($deliveryTag, false, 'micro_events', $routingKey);

        return $message;
    }

    private function prepareOutboxTable(): void
    {
        Schema::dropIfExists('micro_outbox');
        Schema::create('micro_outbox', function ($table): void {
            $table->id();
            $table->string('exchange');
            $table->string('routing_key');
            $table->json('payload');
            $table->unsignedInteger('attempts')->default(0);
            $table->text('error_message')->nullable();
            $table->timestamps();
        });
    }

    private function prepareBootstrapCacheDirectory(): void
    {
        File::ensureDirectoryExists($this->app->basePath('bootstrap/cache'));
    }
}
