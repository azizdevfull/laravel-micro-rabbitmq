<?php

namespace Azizdev\MicroRabbit\Console;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\File;
use ReflectionClass;
use Azizdev\MicroRabbit\Attributes\ConsumeEvent;

class CacheEventsCommand extends Command
{
    protected $signature = 'micro:cache';
    protected $description = 'Microservice eventlarini (Attributes) topib, keshga saqlash';

    public function handle(): int
    {
        $this->info('Eventlar skaner qilinmoqda...');
        $events = [];
        $appPath = app_path();

        // Barcha PHP fayllarni qidirish
        $files = File::allFiles($appPath);

        foreach ($files as $file) {
            $namespace = $this->extractNamespace($file->getRealPath());
            $className = $file->getBasename('.php');

            if ($namespace) {
                $fullClass = $namespace . '\\' . $className;

                if (class_exists($fullClass)) {
                    $reflection = new ReflectionClass($fullClass);
                    $attributes = $reflection->getAttributes(ConsumeEvent::class);

                    if (!empty($attributes)) {
                        $instance = $attributes[0]->newInstance();

                        $events[] = [
                            'routing_key' => $instance->routingKey,
                            'exchange' => $instance->exchange,
                            'queue' => $instance->queue,
                            'class' => $fullClass,
                        ];
                        $this->line("Topildi: [{$instance->routingKey}] -> {$fullClass}");
                    }
                }
            }
        }

        // Keshga saqlash
        $cachePath = \Illuminate\Support\Facades\App::basePath('bootstrap/cache/micro-events.php');
        $export = var_export($events, true);
        File::put($cachePath, "<?php\n\nreturn $export;\n");

        $this->info('Eventlar muvaffaqiyatli keshlandi! Jami: ' . count($events));

        return self::SUCCESS;
    }

    private function extractNamespace(string $file): ?string
    {
        $contents = file_get_contents($file);
        if (preg_match('/namespace\s+(.+?);/', $contents, $matches)) {
            return trim($matches[1]);
        }
        return null;
    }
}