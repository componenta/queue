<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Unit\Codec;

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Exception\DecodingException;
use Componenta\Queue\Exception\InvalidMessageException;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\RawMessage;

const WIRE_CONTENT_TYPE = 'application/vnd.componenta.queue+json;version=1';

function codec(?MessageLimits $limits = null): JsonMessageCodec
{
    return new JsonMessageCodec($limits ?? new MessageLimits(4096, 16384, 2048, 8));
}

function raw(string $body, ?Headers $headers = null): RawMessage
{
    return new RawMessage($body, $headers ?? new Headers(['content-type' => WIRE_CONTENT_TYPE]));
}

/** @param array<string,mixed> $changes */
function wire(array $changes = []): string
{
    return json_encode(array_replace([
        'format' => 'componenta.queue',
        'version' => 1,
        'id' => 'message-1',
        'type' => 'invoice.generate',
        'schemaVersion' => 1,
        'headers' => new \stdClass(),
        'bodyBase64' => 'AA==',
    ], $changes), JSON_THROW_ON_ERROR);
}

it('round-trips opaque bodies and application metadata exactly', function (string $body): void {
    $message = new Message('message-1', new MessageType('invoice.generate', 7), $body, new Headers([
        'x-unicode' => "e\u{0301} 🌍",
        'content-type' => 'application/octet-stream',
    ]));

    $encoded = codec()->encode($message);
    $decoded = codec()->decode($encoded);

    expect($decoded->id)->toBe($message->id)
        ->and($decoded->type->name)->toBe('invoice.generate')
        ->and($decoded->type->schemaVersion)->toBe(7)
        ->and($decoded->body)->toBe($body)
        ->and($decoded->headers->values)->toEqual($message->headers->values)
        ->and($encoded->headers->values)->toBe(['content-type' => WIRE_CONTENT_TYPE]);
})->with([
    'empty' => [''],
    'ASCII' => ['hello'],
    'UTF-8' => ['Привет 🌍'],
    'binary' => ["\0\x01\xff\xfe"],
    'one byte' => ["\xff"],
    'two bytes' => ["\0\xff"],
    'complete three-byte group' => ['abc'],
]);

it('encodes the declared key order and bytewise-sorted headers deterministically', function (): void {
    $message = new Message('message-1', new MessageType('invoice.generate', 1), "\0\xff", new Headers([
        'x-z' => 'last',
        'x-a' => 'first',
    ]));
    $reordered = new Message('message-1', $message->type, $message->body, new Headers([
        'x-a' => 'first',
        'x-z' => 'last',
    ]));

    $encoded = codec()->encode($message);

    expect($encoded->body)->toBe('{"format":"componenta.queue","version":1,"id":"message-1","type":"invoice.generate","schemaVersion":1,"headers":{"x-a":"first","x-z":"last"},"bodyBase64":"AP8="}')
        ->and(codec()->encode($reordered)->body)->toBe($encoded->body);
});

it('preserves mapped wire data across codec reuse and independent limits', function (): void {
    $first = new Message('a', new MessageType('job.run', 1), "\0\xff", new Headers([
        'x-z' => 'last',
        'x-a' => 'first',
    ]));
    $second = new Message('b', new MessageType('job.run', 2), 'later');
    $firstWire = '{"format":"componenta.queue","version":1,"id":"a","type":"job.run","schemaVersion":1,"headers":{"x-a":"first","x-z":"last"},"bodyBase64":"AP8="}';
    $secondWire = '{"format":"componenta.queue","version":1,"id":"b","type":"job.run","schemaVersion":2,"headers":{},"bodyBase64":"bGF0ZXI="}';
    $mappedHeaders = ['content-type' => WIRE_CONTENT_TYPE];
    $shared = codec();
    $heldFirst = $shared->encode($first);
    $restored = unserialize(serialize($shared));

    expect($restored)->toBeInstanceOf(JsonMessageCodec::class);

    foreach ([$shared, clone $shared, $restored] as $variant) {
        $later = $variant->encode($second);

        expect($later->body)->toBe($secondWire)
            ->and($later->headers->values)->toBe($mappedHeaders)
            ->and($variant->encode($first)->body)->toBe($firstWire);
    }

    $wireBytes = strlen($secondWire) + strlen('content-type') + strlen(WIRE_CONTENT_TYPE);
    $smallHeaders = codec(new MessageLimits(100, 4096, 1, 3));
    $smallWire = codec(new MessageLimits(100, $wireBytes - 1, 128, 3));

    expect(fn () => $smallHeaders->encode($second))->toThrow(InvalidMessageException::class)
        ->and(fn () => $smallWire->encode($second))->toThrow(InvalidMessageException::class)
        ->and($shared->encode($second)->body)->toBe($secondWire)
        ->and($heldFirst->body)->toBe($firstWire)
        ->and($heldFirst->headers->values)->toBe($mappedHeaders);
});

it('encodes empty headers as an object and accepts permitted whitespace and member order', function (): void {
    $encoded = codec()->encode(new Message('message-1', new MessageType('invoice.generate', 1), ''));
    $reordered = raw(' { "bodyBase64": "", "headers": {}, "schemaVersion": 1, "type": "invoice.generate", "id": "message-1", "version": 1, "format": "componenta.queue" } ');

    expect(json_decode($encoded->body, false, 512, JSON_THROW_ON_ERROR)->headers)->toBeInstanceOf(\stdClass::class)
        ->and(codec()->decode($reordered)->body)->toBe('');
});

it('accepts uniquely escaped member names and delimiter-rich string values', function (): void {
    $value = 'quoted " text, braces {}[] and slash \\';
    $body = wire(['headers' => (object) ['x-value' => $value]]);
    $body = str_replace('"id":', '"\\u0069d":', $body);
    $body = str_replace('"x-value":', '"\\u0078-value":', $body);

    $decoded = codec()->decode(raw($body));

    expect($decoded->id)->toBe('message-1')
        ->and($decoded->headers->values)->toBe(['x-value' => $value]);
});

it('requires the exact wire content type independently of application headers', function (array $rawHeaders): void {
    $encoded = raw(wire(['headers' => (object) ['content-type' => WIRE_CONTENT_TYPE]]), new Headers($rawHeaders));

    expect(fn () => codec()->decode($encoded))->toThrow(DecodingException::class);
})->with([
    'absent' => [[]],
    'generic JSON' => [['content-type' => 'application/json']],
    'different version' => [['content-type' => 'application/vnd.componenta.queue+json;version=2']],
]);

it('does not merge provider headers into application headers', function (): void {
    $encoded = raw(wire(['headers' => (object) ['x-app' => 'application']]), new Headers([
        'content-type' => WIRE_CONTENT_TYPE,
        'x-provider' => 'transport',
    ]));

    expect(codec()->decode($encoded)->headers->values)->toBe(['x-app' => 'application']);
});

it('rejects malformed and unsupported envelopes through the decoding boundary', function (string $body): void {
    expect(fn () => codec()->decode(raw($body)))->toThrow(DecodingException::class);
})->with([
    'root null' => ['null'],
    'root array' => ['[]'],
    'root scalar' => ['1'],
    'missing fields' => ['{}'],
    'unknown field' => [wire(['unknown' => true])],
    'unsupported format' => [wire(['format' => 'other'])],
    'unsupported wire version' => [wire(['version' => 2])],
    'string wire version' => [wire(['version' => '1'])],
    'float wire version' => [str_replace('"version":1', '"version":1.0', wire())],
    'overflow wire version' => [str_replace('"version":1', '"version":9223372036854775808', wire())],
    'null ID' => [wire(['id' => null])],
    'empty ID' => [wire(['id' => ''])],
    'control ID' => [wire(['id' => "message\u{0085}"])],
    'invalid UTF-8' => [str_replace('message-1', "message\xff", wire())],
    'invalid alias' => [wire(['type' => 'App\\Executable'])],
    'nonpositive schema' => [wire(['schemaVersion' => 0])],
    'string schema' => [wire(['schemaVersion' => '1'])],
    'float schema' => [str_replace('"schemaVersion":1', '"schemaVersion":1.0', wire())],
    'headers array' => [wire(['headers' => []])],
    'headers null' => [wire(['headers' => null])],
    'numeric-only header name' => [wire(['headers' => (object) ['123' => 'value']])],
    'non-string header value' => [wire(['headers' => (object) ['x-value' => 123]])],
    'library header in application map' => [wire(['headers' => (object) ['componenta-private' => 'value']])],
    'non-string body' => [wire(['bodyBase64' => null])],
    'root duplicate' => [str_replace('"id":"message-1"', '"id":"first","id":"message-1"', wire())],
    'escaped root duplicate' => [str_replace('"id":"message-1"', '"\\u0069d":"first","id":"message-1"', wire())],
    'nested header duplicate' => [str_replace('"headers":{}', '"headers":{"x-name":"first","x-name":"second"}', wire())],
    'escaped nested header duplicate' => [str_replace('"headers":{}', '"headers":{"x-name":"first","\\u0078-name":"second"}', wire())],
    'deep malformed object' => [str_replace('"headers":{}', '"headers":{"x":'.str_repeat('[', 20).'0'.str_repeat(']', 20).'}', wire())],
    'invalid JSON syntax' => ['{"format":'],
    'trailing input' => [wire().' true'],
]);

it('accepts a known business type with the largest integer schema without narrowing it', function (): void {
    $decoded = codec()->decode(raw(wire(['schemaVersion' => PHP_INT_MAX])));

    expect($decoded->type->schemaVersion)->toBe(PHP_INT_MAX);
});

it('rejects noncanonical or invalid base64 rather than changing the payload', function (string $base64): void {
    expect(fn () => codec()->decode(raw(wire(['bodyBase64' => $base64]))))->toThrow(DecodingException::class);
})->with([
    'missing padding' => ['AA'],
    'partial padding' => ['AA='],
    'excess padding' => ['AA==='],
    'embedded whitespace' => ['A A=='],
    'trailing newline' => ["AA==\n"],
    'nonzero padding bits' => ['AB=='],
    'invalid length' => ['A==='],
    'URL-safe alphabet' => ['_w=='],
    'padding in middle' => ['AA==AA=='],
    'padding only' => ['='],
    'invalid alphabet' => ['@@@@'],
]);

it('enforces body byte limits symmetrically at the boundary', function (): void {
    $message = new Message('message-1', new MessageType('invoice.generate', 1), "\0\xff");
    $encoded = raw(wire(['bodyBase64' => 'AP8=']));
    $accepted = codec(new MessageLimits(2, 4096, 512, 3));
    $rejected = codec(new MessageLimits(1, 4096, 512, 3));

    expect($accepted->decode($accepted->encode($message))->body)->toBe("\0\xff")
        ->and(fn () => $rejected->encode($message))->toThrow(InvalidMessageException::class)
        ->and(fn () => $rejected->decode($encoded))->toThrow(DecodingException::class);
});

it('counts raw headers as part of the complete wire byte limit', function (): void {
    $message = new Message('message-1', new MessageType('invoice.generate', 1), "\0");
    $encoded = raw(wire());
    $size = strlen($encoded->body) + strlen('content-type') + strlen(WIRE_CONTENT_TYPE);
    $accepted = codec(new MessageLimits(1, $size, 512, 3));
    $rejected = codec(new MessageLimits(1, $size - 1, 512, 3));

    expect($accepted->encode($message)->body)->toBe($encoded->body)
        ->and($accepted->decode($encoded)->body)->toBe("\0")
        ->and(fn () => $rejected->encode($message))->toThrow(InvalidMessageException::class)
        ->and(fn () => $rejected->decode($encoded))->toThrow(DecodingException::class);
});

it('bounds application headers independently of the provider header map', function (): void {
    $headers = new Headers(['x-text' => str_repeat('a', 100)]);
    $message = new Message('message-1', new MessageType('invoice.generate', 1), '', $headers);
    $size = strlen('x-text') + 100;
    $accepted = codec(new MessageLimits(1, 4096, $size, 3));
    $rejected = codec(new MessageLimits(1, 4096, $size - 1, 3));
    $encoded = raw(wire(['headers' => (object) $headers->values, 'bodyBase64' => '']));

    expect($accepted->decode($accepted->encode($message))->headers->values)->toBe($headers->values)
        ->and(fn () => $rejected->encode($message))->toThrow(InvalidMessageException::class)
        ->and(fn () => $rejected->decode($encoded))->toThrow(DecodingException::class);
});

it('bounds provider headers independently even when application headers are empty', function (): void {
    $headers = new Headers(['content-type' => WIRE_CONTENT_TYPE, 'x-provider' => str_repeat('a', 100)]);
    $size = strlen('content-type') + strlen(WIRE_CONTENT_TYPE) + strlen('x-provider') + 100;
    $encoded = raw(wire(), $headers);

    expect(codec(new MessageLimits(1, 4096, $size, 3))->decode($encoded)->headers->values)->toBe([])
        ->and(fn () => codec(new MessageLimits(1, 4096, $size - 1, 3))->decode($encoded))
        ->toThrow(DecodingException::class);
});

it('does not overflow calculations for large configured byte budgets', function (): void {
    $codec = codec(new MessageLimits(PHP_INT_MAX, PHP_INT_MAX, PHP_INT_MAX, 3));
    $message = new Message('message-1', new MessageType('invoice.generate', 1), 'ordinary payload');

    expect($codec->decode($codec->encode($message))->body)->toBe('ordinary payload');
});

it('accounts for exact escaped metadata and base64 size at the complete wire boundary', function (string $body): void {
    $message = new Message('id"\\🌍', new MessageType('invoice.generate', PHP_INT_MAX), $body, new Headers([
        'x-z' => "\0\n\r\t\"\\\u{2028}\u{2029}",
        'x-a' => 'Привет',
    ]));
    $expected = json_encode([
        'format' => 'componenta.queue',
        'version' => 1,
        'id' => $message->id,
        'type' => $message->type->name,
        'schemaVersion' => $message->type->schemaVersion,
        'headers' => (object) ['x-a' => 'Привет', 'x-z' => $message->headers->values['x-z']],
        'bodyBase64' => base64_encode($body),
    ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
    $size = strlen($expected) + strlen('content-type') + strlen(WIRE_CONTENT_TYPE);
    $accepted = codec(new MessageLimits(4096, $size, 512, 3));
    $rejected = codec(new MessageLimits(4096, $size - 1, 512, 3));

    expect($accepted->encode($message)->body)->toBe($expected)
        ->and($accepted->decode($accepted->encode($message))->body)->toBe($body)
        ->and(fn () => $rejected->encode($message))->toThrow(InvalidMessageException::class);
})->with([
    'empty body' => [''],
    'one binary byte' => ["\xff"],
    'two binary bytes' => ["\x00\xff"],
    'three bytes' => ['abc'],
    'longer body' => ['a longer body'],
]);

it('rejects metadata whose minimum wire size cannot fit the remaining budget', function (): void {
    $codec = codec(new MessageLimits(4096, 256, 4096, 3));
    $type = new MessageType('job.run', 1);
    expect(fn () => $codec->encode(new Message(str_repeat('a', 1000), $type, 'body')))
        ->toThrow(InvalidMessageException::class)
        ->and(fn () => $codec->encode(new Message('id', $type, 'body', new Headers(['x-value' => str_repeat('a', 1000)]))))
        ->toThrow(InvalidMessageException::class);
});

it('matches an independent JSON oracle for deterministic binary and escaped metadata samples', function (): void {
    $parts = ['plain', '🌍', "e\u{0301}", "\u{2028}", "\u{2029}", '"', '\\', '/', '{}[],:'];
    for ($index = 0; $index < 96; ++$index) {
        $body = substr(str_repeat(hash('sha256', 'queue-codec-' . $index, true), 4), 0, $index);
        $id = 'sample-' . $index . '-' . $parts[$index % count($parts)];
        $headers = new Headers([
            'x-z' => "\0\n\r\t" . $parts[($index + 2) % count($parts)],
            'x-a' => $parts[($index + 5) % count($parts)],
        ]);
        $message = new Message($id, new MessageType('job.run', $index + 1), $body, $headers);
        $expected = json_encode([
            'format' => 'componenta.queue',
            'version' => 1,
            'id' => $id,
            'type' => 'job.run',
            'schemaVersion' => $index + 1,
            'headers' => (object) ['x-a' => $headers->values['x-a'], 'x-z' => $headers->values['x-z']],
            'bodyBase64' => base64_encode($body),
        ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);

        $size = strlen($expected) + strlen('content-type') + strlen(WIRE_CONTENT_TYPE);
        $accepted = codec(new MessageLimits(max(1, $index), $size, 512, 3));
        $rejected = codec(new MessageLimits(max(1, $index), $size - 1, 512, 3));
        $encoded = $accepted->encode($message);
        $decoded = $accepted->decode($encoded);

        expect($encoded->body)->toBe($expected)
            ->and($decoded->id)->toBe($id)
            ->and($decoded->body)->toBe($body)
            ->and($decoded->type->schemaVersion)->toBe($index + 1)
            ->and($decoded->headers->values)->toBe(['x-a' => $headers->values['x-a'], 'x-z' => $headers->values['x-z']])
            ->and(fn () => $rejected->encode($message))->toThrow(InvalidMessageException::class)
            ->and(fn () => $rejected->decode($encoded))->toThrow(DecodingException::class);
    }
});

it('rejects escaped duplicate field and header names regardless of their positions', function (): void {
    $encoded = wire(['headers' => (object) ['x-name' => 'value']]);
    foreach ([
        str_replace('"id":', '"\u0069\u0064":"shadow","id":', $encoded),
        str_replace('"id":"message-1"', '"id":"message-1","\u0069\u0064":"shadow"', $encoded),
        str_replace('"x-name":', '"\u0078\u002dname":"shadow","x-name":', $encoded),
        str_replace('"x-name":"value"', '"x-name":"value","\u0078\u002dname":"shadow"', $encoded),
    ] as $duplicate) {
        expect(fn () => codec()->decode(raw($duplicate)))->toThrow(DecodingException::class);
    }

    expect(codec()->decode(raw($encoded))->headers->values)->toBe(['x-name' => 'value']);
});

it('rejects unsupported JSON structures even with a permissive configured parser depth', function (): void {
    $codec = codec(new MessageLimits(4096, 100_000, 512, 10_000));
    $nested = str_repeat('[', 1_000).'0'.str_repeat(']', 1_000);
    $valid = wire(['headers' => (object) ['x-name' => 'value [ ] { }']]);

    foreach ([
        '['.$valid.']',
        str_replace('"id":"message-1"', '"id":'.$nested, $valid),
        str_replace('"id":"message-1"', '"id":{"a":"b"}', $valid),
        str_replace('"x-name":"value [ ] { }"', '"x-name":{"a":"b"}', $valid),
        str_replace('"x-name":"value [ ] { }"', '"x-name":["value"]', $valid),
        str_replace('"headers":', '"extra":{}, "headers":', $valid),
    ] as $invalid) {
        expect(fn () => $codec->decode(raw($invalid)))->toThrow(DecodingException::class);
    }

    expect($codec->decode(raw($valid))->headers->values)->toBe(['x-name' => 'value [ ] { }']);
});

it('bounds decoded header names without rejecting escaped names at the exact byte budget', function (): void {
    $codec = codec(new MessageLimits(4096, 100_000, 64, 3));
    $headers = ['x-'.str_repeat('a', 30) => '', 'x-'.str_repeat('b', 30) => ''];
    $valid = wire(['headers' => (object) $headers]);
    $valid = str_replace('"x-', '"\u0078\u002d', $valid);
    expect($codec->decode(raw($valid))->headers->values)->toBe($headers);

    $invalid = str_replace('"headers":{', '"headers":{"extra":"",', $valid);
    expect(fn () => $codec->decode(raw($invalid)))->toThrow(DecodingException::class);
});

it('enforces the decoded body limit for every base64 remainder class', function (int $length): void {
    $payload = substr(str_repeat("\x00\xff\x80\x41", 3), 0, $length);
    $encoded = raw(wire(['bodyBase64' => base64_encode($payload)]));
    $accepted = codec(new MessageLimits($length, 4096, 512, 3));
    $rejected = codec(new MessageLimits($length - 1, 4096, 512, 3));

    expect($accepted->decode($encoded)->body)->toBe($payload)
        ->and(fn () => $rejected->decode($encoded))->toThrow(DecodingException::class);
})->with([3, 4, 5, 6, 7, 8]);

it('accepts a large canonical body at the exact full-wire budget', function (): void {
    $body = str_repeat("\x00\xff\x80\x41", 256);
    $message = new Message('large', new MessageType('job.run', 1), $body);
    $reference = json_encode(json_decode(wire(['id' => 'large', 'type' => 'job.run', 'bodyBase64' => base64_encode($body)]), false, 3, JSON_THROW_ON_ERROR), JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
    $size = strlen($reference) + strlen('content-type') + strlen(WIRE_CONTENT_TYPE);
    $accepted = codec(new MessageLimits(strlen($body), $size, 512, 3));

    expect($accepted->encode($message)->body)->toBe($reference)
        ->and($accepted->decode(raw($reference))->body)->toBe($body)
        ->and(fn () => codec(new MessageLimits(strlen($body), $size - 1, 512, 3))->encode($message))
        ->toThrow(InvalidMessageException::class);
});


it('rejects messages that cannot fit the wire budget before allocating their large encoded envelope', function (string $profile): void {
    // All allocations for the input happen outside the measurement. The
    // budget is the caller's existing limit, not a new message size limit.
    $large = str_repeat('a', 1_048_576);
    $id = 'id';
    $type = new MessageType('job.run', 1);
    $headers = new Headers();
    $body = '';
    $budget = 512;

    switch ($profile) {
        case 'id':
            $id = $large;
            break;
        case 'type':
            $type = new MessageType($large, 1);
            break;
        case 'headers':
            $headers = new Headers(['x-value' => $large]);
            break;
        case 'combined metadata':
            $id = $large;
            $type = new MessageType($large, 1);
            $headers = new Headers(['x-value' => $large]);
            $budget = 2_500_000;
            break;
        case 'body and metadata':
            $id = $large;
            $body = $large;
            $budget = 2_200_000;
            break;
        default:
            throw new \LogicException('Unknown test profile.');
    }

    $message = new Message($id, $type, $body, $headers);
    $codec = codec(new MessageLimits(1_048_576, $budget, 1_100_000, 3));
    $reject = static function () use ($codec, $message): void {
        try {
            $codec->encode($message);
        } catch (InvalidMessageException) {
            return;
        }

        throw new \RuntimeException('Expected an over-budget message to be rejected.');
    };
    $reject();

    $baseline = memory_get_usage(false);
    memory_reset_peak_usage();
    $reject();
    $allocated = memory_get_peak_usage(false) - $baseline;

    expect($allocated)->toBeLessThan(256 * 1024);
})->with(['id', 'type', 'headers', 'combined metadata', 'body and metadata']);

it('accepts a minimal envelope at the exact byte budget even when its application header values are empty', function (): void {
    $headers = new Headers(['a' => '', 'z' => '']);
    $message = new Message('x', new MessageType('a', 1), '', $headers);
    $expected = '{"format":"componenta.queue","version":1,"id":"x","type":"a","schemaVersion":1,"headers":{"a":"","z":""},"bodyBase64":""}';
    $bytes = strlen($expected) + strlen('content-type') + strlen(WIRE_CONTENT_TYPE);
    $accepted = codec(new MessageLimits(1, $bytes, 128, 3));

    expect($accepted->encode($message)->body)->toBe($expected)
        ->and($accepted->decode(raw($expected)))->toEqual($message)
        ->and(fn () => codec(new MessageLimits(1, $bytes - 1, 128, 3))->encode($message))->toThrow(InvalidMessageException::class);
});
