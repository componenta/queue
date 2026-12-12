<?php

declare(strict_types=1);

require dirname(__DIR__) . '/vendor/autoload.php';

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;

$options = getopt('', ['source:', 'bytes:', 'iterations:', 'samples:', 'warmup:', 'scenario:']);
if ($options === false || !isset($options['source']) || !is_string($options['source'])) {
    throw new InvalidArgumentException('Provide --source with a JsonMessageCodec PHP source file.');
}
$source = realpath($options['source']);
if ($source === false || !is_file($source)) {
    throw new InvalidArgumentException('The codec source file does not exist.');
}
$sourceHash = hash_file('sha256', $source);
require $source;

$integer = static function (string $name, int $default, int $minimum = 1) use ($options): int {
    $value = filter_var($options[$name] ?? $default, FILTER_VALIDATE_INT, ['options' => ['min_range' => $minimum]]);
    if ($value === false) {
        throw new InvalidArgumentException('--' . $name . ' must be an integer of at least ' . $minimum . '.');
    }

    return $value;
};
$bytes = $integer('bytes', 256);
if (!in_array($bytes, [256, 65_536], true)) {
    throw new InvalidArgumentException('The supported payload profiles are 256 and 65536 bytes.');
}
$iterations = $integer('iterations', 20_000);
$samples = $integer('samples', 5);
$warmup = $integer('warmup', 1000, 0);
$scenario = $options['scenario'] ?? 'reused_codec';
$body = str_repeat("\x00\xff\x80\x41", intdiv($bytes, 4));
$headerValues = [
    'content-type' => 'application/octet-stream',
    'x-name' => 'Привет 🌍',
    'x-quote' => 'literal "quote" and \\ slash',
];
$limits = new MessageLimits(2_000_000, 4_000_000, 8192, 8);
$codec = new JsonMessageCodec($limits);
$message = new Message('benchmark-message', new MessageType('example.work', 1), $body, new Headers($headerValues));

// Encode the complete documented envelope with the native encoder as the oracle.
// The production codec admits metadata first and appends the encoded body later.
$expected = json_encode([
    'format' => 'componenta.queue',
    'version' => 1,
    'id' => 'benchmark-message',
    'type' => 'example.work',
    'schemaVersion' => 1,
    'headers' => (object) $headerValues,
    'bodyBase64' => base64_encode($body),
], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
$expectedHeaders = ['content-type' => 'application/vnd.componenta.queue+json;version=1'];
$encoded = $codec->encode($message);
if ($encoded->body !== $expected || $encoded->headers->values !== $expectedHeaders) {
    throw new RuntimeException('Independent wire-byte or mapped-header oracle failed.');
}

// The oracle above initializes the fixed shared value before either profile.
// Constructing a fresh codec per iteration is therefore not a cold-process test.
$operation = match ($scenario) {
    'reused_codec' => static fn () => $codec->encode($message),
    'fresh_codec_after_warmup' => static fn () => (new JsonMessageCodec($limits))->encode($message),
    default => throw new InvalidArgumentException('Unsupported codec benchmark scenario.'),
};
for ($index = 0; $index < $warmup; ++$index) {
    $encoded = $operation();
}
$samplesNs = [];
$checksum = 0;
for ($sample = 0; $sample < $samples; ++$sample) {
    $started = hrtime(true);
    for ($index = 0; $index < $iterations; ++$index) {
        $encoded = $operation();
        $checksum += strlen($encoded->body);
    }
    $samplesNs[] = (hrtime(true) - $started) / $iterations;
}
if ($encoded->body !== $expected || $encoded->headers->values !== $expectedHeaders || hash_file('sha256', $source) !== $sourceHash) {
    throw new RuntimeException('The benchmark source or public output changed during measurement.');
}

echo json_encode([
    'source' => $source,
    'source_sha256' => $sourceHash,
    'php' => PHP_VERSION,
    'php_int_size' => PHP_INT_SIZE,
    'opcache_cli' => ini_get('opcache.enable_cli'),
    'jit' => ini_get('opcache.jit'),
    'scenario' => $scenario,
    'shared_value_initialized_before_timing' => true,
    'payload_bytes' => $bytes,
    'wire_body_bytes' => strlen($expected),
    'iterations' => $iterations,
    'warmup' => $warmup,
    'samples_ns' => $samplesNs,
    'checksum' => $checksum,
    'oracle_sha256' => hash('sha256', $expected),
], JSON_THROW_ON_ERROR), "\n";
