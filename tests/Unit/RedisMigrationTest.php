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
