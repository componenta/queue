<?php

declare(strict_types=1);

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\CountAccuracy;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\ReceiverClosedException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureReason;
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

/** Models only the external RESP2 execution seam, not the Queue implementation. */
final class QueueRedisReplySequence implements RedisExecutorInterface
{
    public array $requests = [];

    public function __construct(private array $steps)
    {
    }

    public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
    {
        $this->requests[] = [$command, $arguments, $effect, $keys];
        $step = array_shift($this->steps);
        if ($step === null || $step[0] !== $command) {
            throw new LogicException('Unexpected Redis fixture command: ' . $command);
        }
        if ($step[1] instanceof Throwable) {
            throw $step[1];
        }

        return $step[1];
    }
}

function queueDeliveryCodec(): JsonMessageCodec
{
    return new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
}

function queueDeliveryFields(): array
{
    $raw = queueDeliveryCodec()->encode(new Message(
        'test-operation',
        new MessageType('email.send', 1),
        "body\0\xff",
        new Headers(['locale' => 'ru']),
    ));

    return [
        'body_base64' => base64_encode($raw->body),
        'headers' => json_encode((object) $raw->headers->values, JSON_THROW_ON_ERROR),
        'retry_count' => '2',
        'delivery_offset' => '3',
    ];
}

function queueDeliveryEntry(array $fields): array
{
    $wire = [];
    foreach ($fields as $key => $value) {
        $wire[] = $key;
        $wire[] = $value;
    }

    return ['123-0', $wire];
}

function queueDeliveryReservation(array $fields, mixed $count): array
{
    return [
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [queueDeliveryEntry($fields)]]]],
        ['EVAL', $count],
    ];
}

test('reclaim returns the actual reserved entry and failure capture preserves original fields and selected diagnostics', function (): void {
    $fields = queueDeliveryFields();
    $entry = queueDeliveryEntry($fields + ['unrelated' => 'not part of the message']);
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [$entry], []]],
        ['EVAL', 4],
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and($delivery->metadata()->deliveryCount)->toBe(7)
        ->and($delivery->metadata()->retryCount)->toBe(2)
        ->and($delivery->metadata()->countAccuracy)->toBe(CountAccuracy::Exact)
        ->and($delivery->lease())->toBeNull()
        ->and($delivery->raw()->body)->toBe(base64_decode($fields['body_base64'], true));

    $delivery->fail(new FailureDetails(FailureReason::Rejected, RuntimeException::class, 'Selected diagnostic.'));
    $receiver->close();
    expect(array_column($executor->requests, 0))->toBe(['XGROUP', 'EVAL', 'XAUTOCLAIM', 'EVAL', 'EVAL', 'EVAL']);
    $settlement = $executor->requests[4];
    expect($settlement[3])->toBe(['componenta:queue:{emails}:v1:stream', 'componenta:queue:{emails}:v1:failed'])
        ->and($settlement[2])->toBe(RedisOperationEffect::MayMutate)
        ->and($settlement[1][8])->toBe('append')
        ->and(array_column(array_chunk(array_slice($settlement[1], 9), 2), 1, 0))->toBe([
            ...$fields,
            'original_id' => '123-0',
            'delivery_count' => '7',
            'reason' => 'rejected',
            'exception_type' => RuntimeException::class,
            'description' => 'Selected diagnostic.',
        ]);
});

test('empty pending pages advance the cursor and a repeated cursor resets the scan', function (): void {
    $steps = [];
    foreach (['8-0', '8-0', '0-0'] as $cursor) {
        array_push($steps, ['XGROUP', 'OK'], ['EVAL', 0], ['XAUTOCLAIM', [$cursor, []]], ['XREADGROUP', null]);
    }
    $steps[] = ['EVAL', 0];
    $executor = new QueueRedisReplySequence($steps);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    for ($i = 0; $i < 3; ++$i) {
        expect($receiver->receive())->toBeNull();
    }
    $receiver->close();
    $claims = array_values(array_filter($executor->requests, static fn (array $request): bool => $request[0] === 'XAUTOCLAIM'));
    expect(array_map(static fn (array $request): string => $request[1][4], $claims))
        ->toBe(['0-0', '8-0', '0-0']);
    expect(count($executor->requests))->toBe(13);
});

test('a reservation no longer owned at snapshot time is not delivered or settled', function (): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 0),
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', null],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect($receiver->receive())->toBeNull()
        ->and($receiver->receive())->toBeNull();
    $receiver->close();
    expect(count($executor->requests))->toBe(10)
        ->and($executor->requests[4][2])->toBe(RedisOperationEffect::ReadOnly);
});

test('invalid delivery snapshots do not expose a handle or permit another reservation in the same session', function (
    mixed $nativeCount,
    array $fields,
): void {
    $executor = new QueueRedisReplySequence(queueDeliveryReservation(array_replace(queueDeliveryFields(), $fields), $nativeCount));
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect(fn () => $receiver->receive())->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(5);
})->with([
    'negative count' => [-1, []],
    'string count' => ['1', []],
    'missing count' => [null, []],
    'invalid offset' => [1, ['delivery_offset' => 'not a count']],
    'negative retry count' => [1, ['retry_count' => '-1']],
    'counter overflow' => [2, ['delivery_offset' => (string) (PHP_INT_MAX - 1)]],
    'invalid body encoding' => [1, ['body_base64' => '!']],
    'invalid headers shape' => [1, ['headers' => 'null']],
]);

test('maximum representable counters remain exact and exhausted retry is rejected before settlement dispatch', function (): void {
    $fields = array_replace(queueDeliveryFields(), [
        'retry_count' => (string) PHP_INT_MAX,
        'delivery_offset' => (string) (PHP_INT_MAX - 1),
    ]);
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation($fields, 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec(), maxDeliveries: PHP_INT_MAX))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and($delivery->metadata()->retryCount)->toBe(PHP_INT_MAX)
        ->and($delivery->metadata()->deliveryCount)->toBe(PHP_INT_MAX)
        ->and(fn () => $delivery->retry(0))->toThrow(UnsupportedFeatureException::class)
        ->and(count($executor->requests))->toBe(5);
    $delivery->acknowledge();
    $receiver->close();
    expect(count($executor->requests))->toBe(7);
});

test('default delivery budget permits its final delivery and captures the next reservation', function (int $count, bool $delivered): void {
    $fields = array_replace(queueDeliveryFields(), ['retry_count' => '0', 'delivery_offset' => '0']);
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation($fields, $count),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    if ($delivered) {
        expect($delivery)->not->toBeNull()
            ->and($delivery->metadata()->deliveryCount)->toBe($count);
        $delivery->acknowledge();
    } else {
        expect($delivery)->toBeNull();
    }
    $receiver->close();
    expect($executor->requests[5][3])->toBe([
        'componenta:queue:{emails}:v1:stream',
        'componenta:queue:{emails}:v1:' . ($delivered ? 'stream' : 'failed'),
    ]);
})->with([[20, true], [21, false]]);

test('lost and unconfirmed settlements are terminal before further I/O', function (mixed $result, string $failure): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', $result],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and(fn () => $delivery->acknowledge())->toThrow($failure)
        ->and(fn () => $delivery->retry(0))->toThrow($failure)
        ->and(fn () => $delivery->fail(new FailureDetails(FailureReason::Rejected)))->toThrow($failure)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(6);
})->with([
    'lost' => [0, DeliveryLostException::class],
    'unconfirmed' => [null, IndeterminateOperationException::class],
    'unexpected acknowledgement' => [2, IndeterminateOperationException::class],
]);

test('consumer cleanup failure retains its cause and cannot revive or replay a closed session', function (
    Throwable $failure,
    OperationOutcome $outcome,
): void {
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', null],
        ['EVAL', $failure],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect($receiver->receive())->toBeNull();
    $observed = null;
    try {
        $receiver->close();
    } catch (TransportException $error) {
        $observed = $error;
    }
    expect($observed)->toBeInstanceOf(TransportException::class)
        ->and($observed->outcome)->toBe($outcome)
        ->and($observed->getPrevious())->toBe($failure)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class);
    $receiver->close();
    expect(count($executor->requests))->toBe(5);
})->with([
    [new RedisNotExecutedException('Not sent.'), OperationOutcome::NotApplied],
    [new RedisIndeterminateException('Lost reply.'), OperationOutcome::Indeterminate],
]);

test('closing a receiver before its first poll never dispatches cleanup', function (): void {
    $executor = new QueueRedisReplySequence([]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $receiver->close();
    $receiver->close();
    expect(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and($executor->requests)->toBe([]);
});


test('a malformed reservation reply is not an idle poll or an invitation to reserve more work', function (string $command, mixed $reply): void {
    $steps = [
        ['XGROUP', 'OK'],
        ['EVAL', 0],
    ];
    if ($command === 'XREADGROUP') {
        $steps[] = ['XAUTOCLAIM', ['0-0', [], []]];
    }
    $steps[] = [$command, $reply];

    $executor = new QueueRedisReplySequence($steps);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();

    expect(fn () => $receiver->receive())->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(array_column($executor->requests, 0))->toBe(array_column($steps, 0));
})->with([
    'claim scalar' => ['XAUTOCLAIM', 1],
    'claim missing result' => ['XAUTOCLAIM', null],
    'claim missing entries' => ['XAUTOCLAIM', ['0-0']],
    'claim invalid cursor' => ['XAUTOCLAIM', ['invalid', []]],
    'claim invalid entry list' => ['XAUTOCLAIM', ['0-0', 'invalid']],
    'read scalar' => ['XREADGROUP', 'OK'],
    'read invalid stream shape' => ['XREADGROUP', ['unexpected']],
    'read unexpected destination' => ['XREADGROUP', [['other:stream', []]]],
    'read malformed entry' => ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['123-0']]]]],
    'read malformed field pair' => ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['123-0', ['body_base64']]]]]],
    'read non-string field value' => ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['123-0', ['body_base64', 1]]]]]],
]);

test('group and promotion acknowledgements must be confirmed before reserving a delivery', function (string $command, mixed $reply): void {
    $steps = $command === 'XGROUP' ? [[$command, $reply]] : [['XGROUP', 'OK'], ['EVAL', $reply]];
    $executor = new QueueRedisReplySequence($steps);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();

    expect(fn () => $receiver->receive())->toThrow(TransportException::class)
        ->and(array_column($executor->requests, 0))->toBe(array_column($steps, 0));
})->with([
    'group integer' => ['XGROUP', 1],
    'group null' => ['XGROUP', null],
    'group unexpected status' => ['XGROUP', 'QUEUED'],
    'promotion null' => ['EVAL', null],
    'promotion string' => ['EVAL', '1'],
    'promotion negative count' => ['EVAL', -1],
    'promotion beyond limit' => ['EVAL', 101],
]);
