<?php

declare(strict_types=1);

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\RawMessage;

// One process selects one codec file and one bounded profile. The driver fixes
// runtime flags, process order and the number of independent process pairs.
$options = getopt('', ['source:', 'autoload:', 'profile:']);
if (PHP_SAPI !== 'cli' || $options === false) {
    throw new InvalidArgumentException('Use the CLI with --source, --autoload and --profile.');
}
foreach (['source', 'autoload', 'profile'] as $name) {
    if (!isset($options[$name]) || !is_string($options[$name])) {
        throw new InvalidArgumentException('Provide one string value for --' . $name . '.');
    }
}
$profiles = [
    'small-plain-3' => [256, 3, false, 5000],
    'small-escaped-3' => [256, 3, true, 5000],
    'small-plain-32' => [256, 32, false, 5000],
    'large-plain-3' => [65_536, 3, false, 500],
];
$profile = $options['profile'];
if (!isset($profiles[$profile])) {
    throw new InvalidArgumentException('Unsupported bounded decode profile.');
}
[$bodyBytes, $headerCount, $escapedNames, $iterations] = $profiles[$profile];
$source = realpath($options['source']);
$autoload = realpath($options['autoload']);
if ($source === false || $autoload === false || !is_file($source) || !is_file($autoload)) {
    throw new InvalidArgumentException('Select existing codec and Composer autoload files.');
}
$hashFile = static function (string $file): string {
    $hash = hash_file('sha256', $file);
    if ($hash === false) {
        throw new RuntimeException('Unable to hash source file ' . $file . '.');
    }

    return $hash;
};
$fileHashesBefore = [
    $source => $hashFile($source),
    $autoload => $hashFile($autoload),
    __FILE__ => $hashFile(__FILE__),
];
$codecClass = JsonMessageCodec::class;
$assertNoCodec = static function () use ($codecClass): void {
    if (class_exists($codecClass, false) || interface_exists($codecClass, false) || trait_exists($codecClass, false)) {
        throw new LogicException('A codec definition was loaded before explicit source selection.');
    }
};
$assertNoCodec();
// Keep variables from a custom autoload wrapper out of this script's scope.
(static function (string $file): void {
    require $file;
})($autoload);
$assertNoCodec();

// Throw on a missing or incorrect selected declaration. Composer must never
// supply another JsonMessageCodec as a fallback for either source variant.
spl_autoload_register(static function (string $class) use ($codecClass, $source): void {
    if (strcasecmp($class, $codecClass) !== 0) {
        return;
    }
    require_once $source;
    if (!class_exists($codecClass, false)) {
        throw new LogicException('Selected file did not declare JsonMessageCodec.');
    }
    $file = (new ReflectionClass($codecClass))->getFileName();
    if ($file === false || realpath($file) !== $source) {
        throw new LogicException('Codec declaration does not originate from the selected physical file.');
    }
}, prepend: true);

$definitions = [];
foreach ([
    JsonMessageCodec::class, MessageCodecInterface::class, MessageLimits::class,
    Message::class, MessageType::class, Headers::class, RawMessage::class,
    Componenta\Queue\Exception\DecodingException::class,
    Componenta\Queue\Exception\InvalidMessageException::class,
] as $class) {
    if (!class_exists($class) && !interface_exists($class)) {
        throw new LogicException('Unable to load real queue definition ' . $class . '.');
    }
    $file = (new ReflectionClass($class))->getFileName();
    $path = $file === false ? false : realpath($file);
    if ($path === false) {
        throw new LogicException('Queue definition has no physical source file.');
    }
    $fileHashesBefore[$path] = $hashFile($path);
    $definitions[$class] = ['file' => $path, 'sha256' => $fileHashesBefore[$path]];
}
if ($definitions[$codecClass]['file'] !== $source) {
    throw new LogicException('Selected codec Reflection proof failed.');
}

$iniNames = [
    'opcache.enable_cli', 'opcache.jit', 'opcache.jit_buffer_size',
    'pcov.enabled', 'xdebug.mode', 'memory_limit', 'auto_prepend_file', 'auto_append_file',
];
$ini = [];
foreach ($iniNames as $name) {
    $ini[$name] = ini_get($name);
}
$isOff = static fn (string|false $value): bool => in_array(strtolower((string) $value), ['', '0', 'off', 'disable'], true);
foreach (['opcache.enable_cli', 'opcache.jit', 'opcache.jit_buffer_size', 'pcov.enabled', 'xdebug.mode'] as $name) {
    if (!$isOff($ini[$name])) {
        throw new LogicException('Benchmark requires disabled ' . $name . '.');
    }
}
if (getenv('XDEBUG_MODE') !== 'off' || $ini['auto_prepend_file'] !== '' || $ini['auto_append_file'] !== '') {
    throw new LogicException('Use XDEBUG_MODE=off without automatic prepend/append scripts.');
}
$extensions = [];
foreach (get_loaded_extensions() as $extension) {
    $extensions[$extension] = phpversion($extension);
}
ksort($extensions, SORT_STRING);
$runtime = [
    'php' => PHP_VERSION, 'php_binary' => PHP_BINARY, 'sapi' => PHP_SAPI,
    'integer_bytes' => PHP_INT_SIZE, 'zts' => PHP_ZTS,
    'ini' => $ini, 'ini_loaded_file' => php_ini_loaded_file(),
    'ini_scanned_files' => php_ini_scanned_files(),
    'xdebug_mode_environment' => getenv('XDEBUG_MODE'),
    'extensions' => $extensions, 'gc_enabled' => gc_enabled(),
];

// Expected public values are defined independently of the production encoder
// and decoder. Body bytes include an ordinary opaque binary payload pattern.
$expectedId = 'benchmark-message';
$expectedType = 'example.work';
$expectedSchemaVersion = 1;
$body = str_repeat("\x00\xff\x80\x41", intdiv($bodyBytes, 4));
$headerValues = [
    'content-type' => 'application/octet-stream',
    'x-name' => 'Привет 🌍',
    'x-quote' => 'literal "quote" and \\ slash',
];
if ($headerCount === 32) {
    $headerValues = [];
    for ($index = 0; $index < 32; ++$index) {
        $suffix = str_pad((string) $index, 2, '0', STR_PAD_LEFT);
        $headerValues['x-header-' . $suffix] = 'value-' . $suffix;
    }
}
$nativeExpected = [
    'format' => 'componenta.queue', 'version' => 1, 'id' => $expectedId,
    'type' => $expectedType, 'schemaVersion' => $expectedSchemaVersion,
    'headers' => $headerValues, 'bodyBase64' => base64_encode($body),
];
$nativeEnvelope = $nativeExpected;
$nativeEnvelope['headers'] = (object) $headerValues;
$jsonFlags = JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE;
$wire = json_encode($nativeEnvelope, $jsonFlags, 3);
$escapedMemberCount = 0;
if ($escapedNames) {
    // Escape the first ASCII character of every root/header member name.
    // Values, member order and the decoded public values remain identical.
    foreach (array_merge(array_keys($nativeExpected), array_keys($headerValues)) as $name) {
        $plainToken = json_encode($name, JSON_THROW_ON_ERROR) . ':';
        $escapedToken = '"\\u' . sprintf('%04x', ord($name[0])) . substr($name, 1) . '":';
        $wire = str_replace($plainToken, $escapedToken, $wire, $replacements);
        if ($replacements !== 1) {
            throw new LogicException('Fixture must replace exactly one member name per known field.');
        }
        ++$escapedMemberCount;
    }
}
if (strlen($body) !== $bodyBytes || count($headerValues) !== $headerCount
    || json_decode($wire, true, 3, JSON_THROW_ON_ERROR) !== $nativeExpected) {
    throw new LogicException('Native bounded fixture oracle failed.');
}
$mappedHeaderValues = ['content-type' => 'application/vnd.componenta.queue+json;version=1'];
$raw = new RawMessage($wire, new Headers($mappedHeaderValues));
$limits = new MessageLimits(131_072, 262_144, 8192, 8);
$codec = new JsonMessageCodec($limits);
$checksum = static function (string $id, string $type, int $schemaVersion, string $bytes, array $headers) use ($jsonFlags): string {
    return hash('sha256', json_encode([
        'id' => $id, 'type' => $type, 'schemaVersion' => $schemaVersion,
        'body_sha256' => hash('sha256', $bytes), 'headers' => $headers,
    ], $jsonFlags));
};
$expectedChecksum = $checksum($expectedId, $expectedType, $expectedSchemaVersion, $body, $headerValues);
$verify = static function (Message $decoded) use (
    $expectedId,
    $expectedType,
    $expectedSchemaVersion,
    $body,
    $headerValues,
    $checksum,
    $expectedChecksum,
): string {
    if ($decoded->id !== $expectedId || $decoded->type->name !== $expectedType
        || $decoded->type->schemaVersion !== $expectedSchemaVersion
        || $decoded->body !== $body || $decoded->headers->values !== $headerValues) {
        throw new LogicException('Decoded public values differ from the independent expected fixture.');
    }
    $actual = $checksum($decoded->id, $decoded->type->name, $decoded->type->schemaVersion, $decoded->body, $decoded->headers->values);
    if ($actual !== $expectedChecksum) {
        throw new LogicException('Decoded public-value checksum differs from the independent expected checksum.');
    }

    return $actual;
};
$initialChecksum = $verify($codec->decode($raw));
for ($index = 0; $index < 100; ++$index) {
    $decoded = $codec->decode($raw);
}
$warmupChecksum = $verify($decoded);
$samples = [];
for ($sample = 0; $sample < 3; ++$sample) {
    $beforeChecksum = $verify($decoded);
    unset($decoded);
    $started = hrtime(true);
    for ($index = 0; $index < $iterations; ++$index) {
        $decoded = $codec->decode($raw);
    }
    $elapsed = hrtime(true) - $started;
    $afterChecksum = $verify($decoded);
    $samples[] = [
        'sample' => $sample + 1, 'iterations' => $iterations, 'elapsed_ns' => $elapsed,
        'ns_per_decode' => $elapsed / $iterations,
        'before_checksum' => $beforeChecksum, 'after_checksum' => $afterChecksum,
        'public_values_verified' => true,
    ];
}
$finalChecksum = $verify($decoded);
unset($decoded);
$fileHashesAfter = [];
foreach ($fileHashesBefore as $file => $hash) {
    $fileHashesAfter[$file] = $hashFile($file);
    if ($fileHashesAfter[$file] !== $hash) {
        throw new LogicException('Selected source, autoload, harness or a real queue definition changed during measurement.');
    }
}
if ($raw->body !== $wire || $raw->headers->values !== $mappedHeaderValues) {
    throw new LogicException('Raw fixture changed during measurement.');
}

echo json_encode([
    'schema_version' => 1, 'profile' => $profile, 'pid' => getmypid(),
    'parameters' => [
        'body_bytes' => $bodyBytes, 'header_count' => $headerCount, 'escaped_member_names' => $escapedNames,
        'iterations_per_sample' => $iterations, 'samples' => 3, 'warmup' => 100,
        'limits' => ['body_bytes' => 131_072, 'wire_bytes' => 262_144, 'header_bytes' => 8192, 'json_depth' => 8],
    ],
    'source' => ['file' => $source, 'sha256_before' => $fileHashesBefore[$source], 'sha256_after' => $fileHashesAfter[$source]],
    'autoload' => ['file' => $autoload, 'sha256_before' => $fileHashesBefore[$autoload], 'sha256_after' => $fileHashesAfter[$autoload]],
    'harness' => ['file' => __FILE__, 'sha256_before' => $fileHashesBefore[__FILE__], 'sha256_after' => $fileHashesAfter[__FILE__]],
    'runtime' => $runtime, 'loaded_definitions' => $definitions,
    'file_hashes_before' => $fileHashesBefore, 'file_hashes_after' => $fileHashesAfter,
    'fixture' => [
        'wire_sha256' => hash('sha256', $wire), 'wire_body_bytes' => strlen($wire),
        'body_sha256' => hash('sha256', $body),
        'application_headers_sha256' => hash('sha256', json_encode($headerValues, $jsonFlags)),
        'mapped_headers_sha256' => hash('sha256', json_encode($mappedHeaderValues, $jsonFlags)),
        'escaped_member_count' => $escapedMemberCount,
        'expected_public_values_checksum' => $expectedChecksum, 'native_json_oracle_verified' => true,
    ],
    'validation' => [
        'initial_checksum' => $initialChecksum, 'after_warmup_checksum' => $warmupChecksum,
        'final_checksum' => $finalChecksum, 'public_values_verified' => true,
    ],
    'samples' => $samples,
], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES), "\n";
