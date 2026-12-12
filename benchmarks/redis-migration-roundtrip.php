<?php

declare(strict_types=1);

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\Redis\RedisQueue;
use Componenta\Redis\Transport\PredisExecutor;
use Predis\Client;
use Predis\Response\ServerException;

$root = dirname(__DIR__);
$loader = require $root . '/vendor/autoload.php';
[$script, $variant, $source, $bytes, $samples] = $argv;
$port = getenv('COMPONENTA_TEST_REDIS_PORT');

if (!in_array($variant, ['baseline', 'shared'], true)
    || !is_string($port) || !ctype_digit($port) || (int) $port < 1 || (int) $port > 65535
    || !in_array($bytes, ['256', '65536'], true)
    || !ctype_digit($samples) || (int) $samples < 1 || (int) $samples > 2000) {
    throw new InvalidArgumentException('Use the explicit disposable loopback benchmark fixture.');
}

$source = realpath($source);
if ($source === false || !is_file($source . '/Redis/RedisQueue.php')) {
    throw new RuntimeException('Queue source tree is missing.');
}

$loader->setPsr4('Componenta\\Queue\\', [$source]);
if ((new ReflectionClass(RedisQueue::class))->getFileName() !== $source . '/Redis/RedisQueue.php') {
    throw new RuntimeException('Unexpected Queue source revision loaded.');
}

$parameters = [
    'host' => '127.0.0.1',
    'port' => (int) $port,
    'timeout' => 2.0,
    'read_write_timeout' => 2.0,
];
$observer = new Client($parameters);
$baseline = null;
$shared = null;
$receiver = null;
$name = 'redis-migration-bench-' . bin2hex(random_bytes(12));
$prefix = 'componenta:queue:{' . $name . '}:v1';
$codec = new JsonMessageCodec(new MessageLimits(100_000, 300_000, 4096, 8));
$body = substr(str_repeat(hash('sha256', 'redis-migration-benchmark', true), 2048), 0, (int) $bytes);
$type = new MessageType('bench.work', 1);
$headers = new Headers(['locale' => 'ru']);
$latencies = [];
$publish = [];
$consume = [];

try {
    if ($variant === 'baseline') {
        $baseline = new Client($parameters);
        $command = static function (string $command, string|int|float ...$arguments) use ($baseline): mixed {
            $result = $baseline->executeRaw([$command, ...array_map(strval(...), $arguments)], $error);
            if ($error) {
                throw new ServerException((string) $result);
            }

            return $result;
        };
        $queue = new RedisQueue($command, $name, $codec, visibilityTimeoutMilliseconds: 60_000);
    } else {
        $shared = new PredisExecutor($parameters);
        $queue = new RedisQueue($shared, $name, $codec, visibilityTimeoutMilliseconds: 60_000);
    }

    $publisher = $queue->publisher();
    $receiver = $queue->receiver();
    $warmup = 50;
    for ($i = 0; $i < $warmup + (int) $samples; ++$i) {
        $message = new Message('benchmark-' . $i, $type, $body, $headers);
        $start = hrtime(true);
        $publisher->publish($message);
        $published = hrtime(true);
        $delivery = $receiver->receive();
        if ($delivery === null || $codec->decode($delivery->raw()) != $message
            || $delivery->metadata()->deliveryCount !== 1 || $delivery->metadata()->retryCount !== 0) {
            throw new RuntimeException('A measured round trip did not preserve the expected delivery.');
        }
        $delivery->acknowledge();
        $finished = hrtime(true);
        if ($i >= $warmup) {
            $latencies[] = $finished - $start;
            $publish[] = $published - $start;
            $consume[] = $finished - $published;
        }
    }

    $receiver->close();
    $receiver = null;
    $pending = $observer->executeRaw(['XPENDING', $prefix . ':stream', 'componenta-queue'], $error);
    if ($error || ($pending[0] ?? null) !== 0) {
        throw new RuntimeException('Benchmark left an outstanding reservation.');
    }
    foreach ([['XLEN', ':stream'], ['XLEN', ':failed'], ['ZCARD', ':delayed']] as [$command, $suffix]) {
        if ($observer->executeRaw([$command, $prefix . $suffix], $error) !== 0 || $error) {
            throw new RuntimeException('Benchmark left stored work.');
        }
    }

    echo json_encode([
        'variant' => $variant,
        'bytes' => (int) $bytes,
        'latencies_ns' => $latencies,
        'publish_ns' => $publish,
        'consume_ns' => $consume,
    ], JSON_THROW_ON_ERROR) . PHP_EOL;
} finally {
    try {
        $receiver?->close();
    } finally {
        try {
            $observer->executeRaw(['DEL', $prefix . ':stream', $prefix . ':failed', $prefix . ':delayed']);
        } finally {
            $shared?->close();
            $baseline?->disconnect();
            $observer->disconnect();
        }
    }
}
