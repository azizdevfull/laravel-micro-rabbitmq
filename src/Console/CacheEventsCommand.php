<?php

namespace Azizdev\MicroRabbit\Console;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Azizdev\MicroRabbit\Attributes\MicroConfig;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\App;
use Illuminate\Support\Facades\File;
use ReflectionClass;

class CacheEventsCommand extends Command
{
    protected $signature = 'micro:cache';

    protected $description = 'Microservice eventlarini (Attributes) topib, optimallashtirib keshga saqlash';

    public function handle(): int
    {
        $this->info('Eventlar skaner qilinmoqda va optimallashtirilmoqda...');
        $events = [];
        $files = $this->discoverFiles();

        foreach ($files as $file) {
            $namespace = $this->extractNamespace($file->getRealPath());
            $className = $file->getBasename('.php');

            if ($namespace) {
                $fullClass = $namespace.'\\'.$className;

                if (class_exists($fullClass)) {
                    $reflection = new ReflectionClass($fullClass);

                    // 1. Asosiy Event attributini qidiramiz
                    $consumeAttributes = $reflection->getAttributes(ConsumeEvent::class);

                    if (! empty($consumeAttributes)) {
                        $instance = $consumeAttributes[0]->newInstance();

                        // =========================================================
                        // 🚀 AoT OPTIMIZATSIYA: Worker charchamasligi uchun
                        // barcha sozlamalarni shu yerning o'zida hisoblab qo'yamiz!
                        // =========================================================
                        $maxR = config('micro-rabbitmq.retry.max_attempts', 3);
                        $delayM = config('micro-rabbitmq.retry.delay_ms', 10000);
                        $retryE = config('micro-rabbitmq.retry.enabled', true);

                        // A) Propertilarni o'qish ($tries = 5)
                        $defaultProps = $reflection->getDefaultProperties();
                        $maxR = $defaultProps['tries'] ?? $maxR;
                        $retryE = $defaultProps['enableRetry'] ?? $retryE;

                        // B) MicroConfig attributini o'qish (#[MicroConfig(...)])
                        $configAttributes = $reflection->getAttributes(MicroConfig::class);
                        if (! empty($configAttributes)) {
                            $configInstance = $configAttributes[0]->newInstance();
                            $maxR = $configInstance->tries ?? $maxR;
                            $delayM = $configInstance->delayMs ?? $delayM;
                            $retryE = $configInstance->retry ?? $retryE;
                        }

                        $events[] = [
                            'routing_key' => $instance->routingKey,
                            'exchange' => $instance->exchange,
                            'queue' => $instance->queue,
                            'class' => $fullClass,
                            'config' => [ // WORKER UCHUN TAYYOR OVQAT
                                'maxRetries' => $maxR,
                                'retryDelay' => $delayM,
                                'isRetryEnabled' => $retryE,
                                'hasRules' => $reflection->hasMethod('rules'), // Bojxona bormi?
                            ],
                        ];
                        $this->line("Topildi va keshlandi: [{$instance->routingKey}] -> {$fullClass}");
                    }
                }
            }
        }

        // Keshga saqlash
        $cachePath = App::basePath('bootstrap/cache/micro-events.php');
        $export = var_export($events, true);
        File::put($cachePath, "<?php\n\n// DIQQAT: Avtomatik generatsiya qilingan fayl. Qo'lda o'zgartirmang!\nreturn $export;\n");

        $this->info('Eventlar muvaffaqiyatli keshlandi! Jami: '.count($events));

        return self::SUCCESS;
    }

    private function discoverFiles(): array
    {
        $scanPaths = config('micro-rabbitmq.paths', config('micro-rabbitmq.discovery.scan_paths', [app_path()]));
        $scanPaths = is_array($scanPaths) ? $scanPaths : [$scanPaths];
        $collectedFiles = [];
        $seen = [];

        foreach ($scanPaths as $rawPath) {
            $resolvedPath = $this->resolveScanPath((string) $rawPath);

            if (! $resolvedPath || ! is_dir($resolvedPath)) {
                $this->warn("Skaner o'tkazib yuborildi (papka topilmadi): {$rawPath}");

                continue;
            }

            $this->line("Skan qilinmoqda: {$resolvedPath}");

            foreach (File::allFiles($resolvedPath) as $file) {
                if ($file->getExtension() !== 'php') {
                    continue;
                }

                $filePath = $file->getRealPath();
                if (! $filePath || isset($seen[$filePath])) {
                    continue;
                }

                $seen[$filePath] = true;
                $collectedFiles[] = $file;
            }
        }

        return $collectedFiles;
    }

    private function resolveScanPath(string $path): ?string
    {
        $trimmed = trim($path);
        if ($trimmed === '') {
            return null;
        }

        $absolutePath = str_starts_with($trimmed, DIRECTORY_SEPARATOR) ? $trimmed : base_path($trimmed);
        $realPath = realpath($absolutePath);

        return $realPath !== false ? $realPath : $absolutePath;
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
