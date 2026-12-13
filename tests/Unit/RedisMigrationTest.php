<?php

declare(strict_types=1);

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\Headers;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\OperationOutcome;
use Componenta\Queue\Redis\RedisQueue;
use Componenta\Redis\Exception\RedisIndeterminateException;
use Componenta\Redis\Exception\RedisNotExecutedException;
use Componenta\Redis\RedisExecutorInterface;
use Componenta\Redis\RedisOperationEffect;

function redisMigrationCodec(): JsonMessageCodec
{
    return new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
}

function redisMigrationMessage(): Message
{
    return new Message('operation-1', new MessageType('email.send', 1), "opaque\0\xff", new Headers(['locale' => 'ru']));
}

test('queue publication uses shared Redis execution and the original physical key', function (): void {
    $executor = new class () implements RedisExecutorInterface {
        public array $requests = [];

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string
        {
            $this->requests[] = [$command, $arguments, $effect, $keys];

            return '1-0';
        }
    };
    $codec = redisMigrationCodec();
    $message = redisMigrationMessage();
    $queue = new RedisQueue($executor, 'emails', $codec, prefix: 'componenta:queue:');
    $queue->publisher()->publish($message);
    $raw = $codec->encode($message);
    $key = 'componenta:queue:{emails}:v1:stream';

    expect($executor->requests)->toBe([
        [
            'XADD',
            [
                $key, '*', 'body_base64', base64_encode($raw->body),
                'headers', json_encode((object) $raw->headers->values, JSON_THROW_ON_ERROR),
                'retry_count', '0', 'delivery_offset', '0',
            ],
            RedisOperationEffect::MayMutate,
            [$key],
        ],
    ]);
});

test('queue prepares an existing group only from the structured Redis BUSYGROUP code', function (): void {
    $executor = new class () implements RedisExecutorInterface {
        public array $requests = [];

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            $this->requests[] = [$command, $arguments, $effect, $keys];

            return match ($command) {
                'XGROUP' => throw new RedisIndeterminateException('Redis command failed.', 'BUSYGROUP'),
                'EVAL' => 0,
                'XAUTOCLAIM' => ['0-0', [], []],
                'XREADGROUP' => null,
            };
        }
    };
    $queue = new RedisQueue($executor, 'emails', redisMigrationCodec());
    expect($queue->receiver()->receive())->toBeNull();

    $requests = $executor->requests;
    $stream = 'componenta:queue:{emails}:v1:stream';
    $delayed = 'componenta:queue:{emails}:v1:delayed';
    expect(array_column($requests, 0))->toBe(['XGROUP', 'EVAL', 'XAUTOCLAIM', 'XREADGROUP'])
        ->and(array_column($requests, 2))->toBe(array_fill(0, 4, RedisOperationEffect::MayMutate))
        ->and(array_column($requests, 3))->toBe([[$stream], [$delayed, $stream], [$stream], [$stream]])
        ->and($requests[1][1][1])->toBe('2')
        ->and($requests[1][1][2])->toBe($delayed)
        ->and($requests[1][1][3])->toBe($stream)
        ->and($requests[1][1][4])->toBe('100')
        ->and($requests[2][1][3])->toBe('300000')
        ->and($requests[2][1][6])->toBe('1');
});

test('queue does not suppress an unrelated error merely mentioning BUSYGROUP', function (): void {
    $executor = new class () implements RedisExecutorInterface {
        public int $calls = 0;

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            ++$this->calls;
            throw new RedisIndeterminateException('ERR diagnostic contains BUSYGROUP text.', 'ERR');
        }
    };
    $queue = new RedisQueue($executor, 'emails', redisMigrationCodec());
    expect(fn () => $queue->receiver()->receive())->toThrow(TransportException::class)
        ->and($executor->calls)->toBe(1);
});

test('queue distinguishes proven non-execution from uncertain publication', function (Throwable $failure, OperationOutcome $outcome): void {
    $executor = new class ($failure) implements RedisExecutorInterface {
        public function __construct(private Throwable $failure)
        {
        }

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            throw $this->failure;
        }
    };
    $queue = new RedisQueue($executor, 'emails', redisMigrationCodec());
    $observed = null;
    try {
        $queue->publisher()->publish(redisMigrationMessage());
    } catch (TransportException $error) {
        $observed = $error;
    }
    expect($observed)->toBeInstanceOf(TransportException::class)
        ->and($observed->outcome)->toBe($outcome)
        ->and($observed->getPrevious())->toBe($failure);
})->with([
    'not executed' => [new RedisNotExecutedException('Not sent.'), OperationOutcome::NotApplied],
    'indeterminate' => [new RedisIndeterminateException('Reply lost.'), OperationOutcome::Indeterminate],
]);

test('publication preserves pre-dispatch validation refusal and permits only an explicit retry', function (int $delay): void {
    $failure = new InvalidArgumentException('Local Redis validation rejected the request before dispatch.');
    $executor = new class ($failure) implements RedisExecutorInterface {
        public array $commands = [];

        public function __construct(private InvalidArgumentException $failure)
        {
        }

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            $this->commands[] = $command;
            if (count($this->commands) === 1) {
                throw $this->failure;
            }

            return $command === 'XADD' ? '1-0' : 1;
        }
    };
    $publisher = (new RedisQueue($executor, 'emails', redisMigrationCodec()))->publisher();
    $observed = null;
    try {
        $publisher->publish(redisMigrationMessage(), $delay);
    } catch (TransportException $error) {
        $observed = $error;
    }
    $command = $delay === 0 ? 'XADD' : 'EVAL';
    expect($observed)->toBeInstanceOf(TransportException::class)
        ->and($observed->outcome)->toBe(OperationOutcome::NotApplied)
        ->and($observed->getPrevious())->toBe($failure)
        ->and($executor->commands)->toBe([$command]);

    $publisher->publish(redisMigrationMessage(), $delay);
    expect($executor->commands)->toBe([$command, $command]);
})->with(['immediate' => [0], 'delayed' => [1]]);


/** Stand-in for the shared external Redis execution boundary. */
function queueValidationExecutor(): RedisExecutorInterface
{
    return new class () implements RedisExecutorInterface {
        public array $requests = [];

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            $this->requests[] = [$command, $arguments, $effect, $keys];

            return match ($command) {
                'XADD' => '1-0',
                'EVAL' => 1,
                default => throw new LogicException('Unexpected fixture command.'),
            };
        }
    };
}

test('invalid queue destination configuration does not dispatch Redis commands', function (array $options): void {
    $executor = queueValidationExecutor();
    expect(fn () => new RedisQueue($executor, ...($options + [
        'name' => 'emails',
        'codec' => redisMigrationCodec(),
    ])))->toThrow(InvalidArgumentException::class)
        ->and($executor->requests)->toBe([]);
})->with([
    'empty name' => [['name' => '']],
    'blank name' => [['name' => '  ']],
    'invalid UTF-8 name' => [['name' => "\xff"]],
    'control character in name' => [['name' => "email\n"]],
    'opening brace in name' => [['name' => 'email{']],
    'closing brace in name' => [['name' => 'email}']],
    'empty prefix' => [['prefix' => '']],
    'blank prefix' => [['prefix' => ' ']],
    'separator-only prefix' => [['prefix' => ':::']],
    'brace in prefix' => [['prefix' => 'queue{tag}']],
    'zero visibility' => [['visibilityTimeoutMilliseconds' => 0]],
    'negative visibility' => [['visibilityTimeoutMilliseconds' => -1]],
    'too large visibility' => [['visibilityTimeoutMilliseconds' => 2147483648]],
    'zero promotion size' => [['delayedBatchSize' => 0]],
    'negative promotion size' => [['delayedBatchSize' => -1]],
    'zero delivery budget' => [['maxDeliveries' => 0]],
    'negative delivery budget' => [['maxDeliveries' => -1]],
]);

test('valid queue configuration preserves exact name bytes and accepts minimum positive bounds', function (): void {
    $executor = queueValidationExecutor();
    $queue = new RedisQueue(
        $executor,
        ' письма ',
        redisMigrationCodec(),
        prefix: 'jobs:::',
        visibilityTimeoutMilliseconds: 1,
        delayedBatchSize: 1,
        maxDeliveries: 1,
    );
    expect($executor->requests)->toBe([]);
    $queue->publisher()->publish(redisMigrationMessage());
    expect($executor->requests[0][3])->toBe(['jobs:{ письма }:v1:stream']);
});

test('out-of-range publication or receive duration is rejected before Redis dispatch', function (int $milliseconds): void {
    $executor = queueValidationExecutor();
    $queue = new RedisQueue($executor, 'emails', redisMigrationCodec());
    expect(fn () => $queue->publisher()->publish(redisMigrationMessage(), $milliseconds))
        ->toThrow(InvalidArgumentException::class)
        ->and(fn () => $queue->receiver()->receive($milliseconds))
        ->toThrow(InvalidArgumentException::class)
        ->and($executor->requests)->toBe([]);
})->with([-1, 2147483648, PHP_INT_MAX]);

test('maximum valid queue delay is passed as an exact decimal string', function (): void {
    $executor = queueValidationExecutor();
    $queue = new RedisQueue($executor, 'emails', redisMigrationCodec(), visibilityTimeoutMilliseconds: 2147483647);
    $queue->publisher()->publish(redisMigrationMessage(), 2147483647);
    expect(count($executor->requests))->toBe(1)
        ->and($executor->requests[0][0])->toBe('EVAL')
        ->and($executor->requests[0][1][1])->toBe('1')
        ->and($executor->requests[0][1][3])->toBe('2147483647')
        ->and($executor->requests[0][2])->toBe(RedisOperationEffect::MayMutate)
        ->and($executor->requests[0][3])->toBe(['componenta:queue:{emails}:v1:delayed']);
});

test('publication does not certify success from an unconfirmed reply', function (int $delay, string|int|array|null $reply): void {
    $executor = new class ($reply) implements RedisExecutorInterface {
        public int $calls = 0;

        public function __construct(private string|int|array|null $reply)
        {
        }

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            ++$this->calls;

            return $this->reply;
        }
    };
    $queue = new RedisQueue($executor, 'emails', redisMigrationCodec());
    expect(fn () => $queue->publisher()->publish(redisMigrationMessage(), $delay))
        ->toThrow(IndeterminateOperationException::class)
        ->and($executor->calls)->toBe(1);
})->with([
    'missing XADD result' => [0, null],
    'array XADD result' => [0, []],
    'integer XADD result' => [0, 1],
    'empty XADD result' => [0, ''],
    'invalid XADD result' => [0, 'OK'],
    'zero XADD stream ID' => [0, '0-0'],
    'zero scheduled count' => [1, 0],
    'string scheduled count' => [1, '1'],
    'array scheduled count' => [1, [1]],
]);


test('publication with a custom codec preserves an empty raw header map as a JSON object', function (): void {
    $codec = new class () implements \Componenta\Queue\MessageCodecInterface {
        public function encode(Message $message): \Componenta\Queue\RawMessage
        {
            return new \Componenta\Queue\RawMessage($message->body, new Headers());
        }

        public function decode(\Componenta\Queue\RawMessage $message): Message
        {
            throw new LogicException('Publication must not decode a message.');
        }
    };
    $executor = queueValidationExecutor();
    $queue = new RedisQueue($executor, 'emails', $codec);
    $queue->publisher()->publish(redisMigrationMessage());
    $queue->publisher()->publish(redisMigrationMessage(), 1);
    $wire = array_column(array_chunk(array_slice($executor->requests[0][1], 2), 2), 1, 0);
    $delayed = json_decode($executor->requests[1][1][4], true, 3, JSON_THROW_ON_ERROR);
    expect($wire['headers'])->toBe('{}')
        ->and($delayed['headers'])->toBe('{}')
        ->and(base64_decode($wire['body_base64'], true))->toBe(redisMigrationMessage()->body)
        ->and($delayed['body_base64'])->toBe($wire['body_base64']);
});
