<?php

declare(strict_types=1);

use Componenta\Clock\ManualMonotonicClock;
use Componenta\Clock\ManualSleeper;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\Clock\SleeperInterface;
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
use Componenta\Queue\RawMessage;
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
        if ($step[1] instanceof Closure) {
            return ($step[1])();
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

test('publication records exact wire fields and accepts the full positive delay boundary', function (): void {
    $stream = 'test:queue:{emails}:v1:stream';
    $delayed = 'test:queue:{emails}:v1:delayed';
    $executor = new QueueRedisReplySequence([
        ['XADD', '12-3'],
        ['EVAL', 1],
        ['EVAL', 1],
    ]);
    $publisher = (new RedisQueue($executor, 'emails', queueDeliveryCodec(), 'test:queue:'))->publisher();
    $message = new Message('publish-1', new MessageType('email.send', 1), "\0payload\xff", new Headers(['locale' => 'ru']));

    $publisher->publish($message);
    $publisher->publish($message, 2_147_483_647);
    $publisher->publish($message, 2_147_483_647);

    [$command, $arguments, $effect, $keys] = $executor->requests[0];
    expect([$command, $effect, $keys])->toBe(['XADD', RedisOperationEffect::MayMutate, [$stream]]);
    expect(array_slice($arguments, 0, 2))->toBe([$stream, '*']);
    $fields = [];
    foreach (array_chunk(array_slice($arguments, 2), 2) as [$key, $value]) {
        expect($fields)->not->toHaveKey($key);
        $fields[$key] = $value;
    }
    expect(array_keys($fields))->toBe(['body_base64', 'headers', 'retry_count', 'delivery_offset'])
        ->and($fields['retry_count'])->toBe('0')
        ->and($fields['delivery_offset'])->toBe('0');
    $headers = json_decode($fields['headers'], true, flags: JSON_THROW_ON_ERROR);
    $body = base64_decode($fields['body_base64'], true);
    expect($body)->toBeString()
        ->and($headers)->toBe(['content-type' => 'application/vnd.componenta.queue+json;version=1']);
    $decoded = queueDeliveryCodec()->decode(new RawMessage($body, new Headers($headers)));
    expect($decoded->id)->toBe('publish-1')
        ->and($decoded->type->name)->toBe('email.send')
        ->and($decoded->type->schemaVersion)->toBe(1)
        ->and($decoded->headers->values)->toBe(['locale' => 'ru'])
        ->and($decoded->body)->toBe("\0payload\xff");

    $ids = [];
    foreach (array_slice($executor->requests, 1) as [$command, $arguments, $effect, $keys]) {
        expect([$command, $effect, $keys])->toBe(['EVAL', RedisOperationEffect::MayMutate, [$delayed]]);
        expect(array_slice($arguments, 1, 3))->toBe(['1', $delayed, '2147483647']);
        $member = json_decode($arguments[4], true, flags: JSON_THROW_ON_ERROR);
        expect($member['id'])->toMatch('/\A[0-9a-f]{32}\z/');
        $ids[] = $member['id'];
        unset($member['id']);
        expect($member)->toBe($fields);
    }
    expect($ids)->toHaveCount(2)->and($ids[0])->not->toBe($ids[1]);
});

test('publication rejects invalid delays before dispatch', function (int $delay): void {
    $executor = new QueueRedisReplySequence([]);
    $publisher = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->publisher();
    $message = new Message('publish-2', new MessageType('email.send', 1), 'body');

    expect(fn () => $publisher->publish($message, $delay))->toThrow(InvalidArgumentException::class);
    expect($executor->requests)->toBe([]);
})->with([-1, 2_147_483_648]);

test('publication classifies unconfirmed replies and preserves transport failures', function (
    string $command,
    int $delay,
    mixed $reply,
    OperationOutcome $outcome,
    string $diagnostic,
): void {
    $executor = new QueueRedisReplySequence([[$command, $reply]]);
    $publisher = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->publisher();
    $message = new Message('publish-3', new MessageType('email.send', 1), 'body');

    try {
        $publisher->publish($message, $delay);
        $this->fail('Expected publication to fail.');
    } catch (TransportException $error) {
        expect($error::class)->toBe($outcome === OperationOutcome::NotApplied
            ? TransportException::class : IndeterminateOperationException::class)
            ->and($error->outcome)->toBe($outcome)
            ->and($error->getMessage())->toBe($diagnostic)
            ->and($error->getPrevious())->toBe($reply instanceof Throwable ? $reply : null);
    }
    expect($executor->requests)->toHaveCount(1);
})->with([
    'reserved stream ID' => ['XADD', 0, '0-0', OperationOutcome::Indeterminate, 'Redis did not confirm the queue publication.'],
    'invalid stream ID' => ['XADD', 0, '', OperationOutcome::Indeterminate, 'Redis did not confirm the queue publication.'],
    'unconfirmed insert' => ['EVAL', 1, 0, OperationOutcome::Indeterminate, 'Redis did not confirm the queue publication.'],
    'wrong reply type' => ['EVAL', 1, '1', OperationOutcome::Indeterminate, 'Redis did not confirm the queue publication.'],
    'before dispatch' => ['XADD', 0, new RedisNotExecutedException('Not sent.'), OperationOutcome::NotApplied, 'Redis queue publication was not executed.'],
    'local rejection' => ['EVAL', 1, new InvalidArgumentException('Local validation rejected publication.'), OperationOutcome::NotApplied, 'Redis queue publication was not executed.'],
    'unknown outcome' => ['XADD', 0, new RuntimeException('No reply.'), OperationOutcome::Indeterminate, 'Redis queue publication was not confirmed.'],
]);

test('delivery metadata retains its received timestamp after a caller reinitializes the returned date', function (): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();

    try {
        $delivery = $receiver->receive();
        if ($delivery === null) {
            throw new LogicException('Expected the configured Redis reservation to produce a delivery.');
        }
        $metadata = $delivery->metadata();
        $date = $metadata->receivedAt;
        $originalTimestamp = $date->format('U.u');

        $date->__construct($date->modify('+1 day')->format('Y-m-d\TH:i:s.uP'));

        $heldTimestamp = $metadata->receivedAt->format('U.u');
        $repeatedTimestamp = $delivery->metadata()->receivedAt->format('U.u');
        $delivery->acknowledge();
    } finally {
        $receiver->close();
    }

    expect($heldTimestamp)->toBe($originalTimestamp)
        ->and($repeatedTimestamp)->toBe($originalTimestamp);
});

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
    $stream = 'componenta:queue:{emails}:v1:stream';
    $consumer = $claims[0][1][2];
    expect($consumer)->toMatch('/\Aqueue:[0-9a-f]{32}\z/');
    foreach (['0-0', '8-0', '0-0'] as $index => $cursor) {
        expect($claims[$index])->toBe([
            'XAUTOCLAIM',
            [$stream, 'componenta-queue', $consumer, '300000', $cursor, 'COUNT', '1'],
            RedisOperationEffect::MayMutate,
            [$stream],
        ]);
    }
    $reads = array_values(array_filter($executor->requests, static fn (array $request): bool => $request[0] === 'XREADGROUP'));
    expect($reads)->toBe(array_fill(0, 3, [
        'XREADGROUP',
        ['GROUP', 'componenta-queue', $consumer, 'COUNT', '1', 'STREAMS', $stream, '>'],
        RedisOperationEffect::MayMutate,
        [$stream],
    ]));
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
    'negative offset with positive total' => [2, ['delivery_offset' => '-1']],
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
    'local pre-dispatch validation' => [new InvalidArgumentException('Local validation rejected cleanup before dispatch.'), OperationOutcome::NotApplied],
]);

test('failed cleanup immediately revokes the active delivery and keeps repeated close local', function (
    Throwable $failure,
    OperationOutcome $outcome,
    string $exception,
): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', $failure],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();

    try {
        $delivery = $receiver->receive();
        if ($delivery === null) {
            throw new LogicException('Expected the configured Redis reservation to produce a delivery.');
        }
        $observed = null;
        try {
            $receiver->close();
        } catch (TransportException $error) {
            $observed = $error;
        }
        $requestsAfterClose = $executor->requests;

        expect($observed)->toBeInstanceOf($exception)
            ->and($observed->outcome)->toBe($outcome)
            ->and($observed->getPrevious())->toBe($failure)
            ->and(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class)
            ->and(fn () => $delivery->retry(0))->toThrow(DeliveryStateException::class)
            ->and(fn () => $delivery->fail(new FailureDetails(FailureReason::Rejected)))->toThrow(DeliveryStateException::class)
            ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
            ->and($executor->requests)->toBe($requestsAfterClose);

        $receiver->close();
        expect($executor->requests)->toBe($requestsAfterClose);
    } catch (Throwable $primary) {
        try {
            $receiver->close();
        } catch (Throwable) {
            // Cleanup must not replace the first failure of this contract check.
        }
        throw $primary;
    }
})->with([
    'cleanup was not dispatched' => [new RedisNotExecutedException('Not sent.'), OperationOutcome::NotApplied, TransportException::class],
    'cleanup outcome is unknown' => [new RedisIndeterminateException('Lost reply.'), OperationOutcome::Indeterminate, IndeterminateOperationException::class],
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


test('retry preserves the original message and exact counters in either destination', function (int $delay): void {
    $fields = queueDeliveryFields();
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation($fields + ['external' => 'not part of the stored envelope'], 4),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and($delivery->metadata()->deliveryCount)->toBe(7)
        ->and($delivery->metadata()->retryCount)->toBe(2);

    $delivery->retry($delay);
    $receiver->close();
    $request = $executor->requests[5];
    $expected = array_replace($fields, ['retry_count' => '3', 'delivery_offset' => '7']);
    expect($request[2])->toBe(RedisOperationEffect::MayMutate)
        ->and($request[3])->toBe([
            'componenta:queue:{emails}:v1:stream',
            'componenta:queue:{emails}:v1:' . ($delay === 0 ? 'stream' : 'delayed'),
        ]);
    if ($delay === 0) {
        expect($request[1][8])->toBe('append')
            ->and(array_column(array_chunk(array_slice($request[1], 9), 2), 1, 0))->toBe($expected);
    } else {
        expect($request[1][8])->toBe('delay')
            ->and($request[1][9])->toBe((string) $delay);
        $member = json_decode($request[1][10], true, 3, JSON_THROW_ON_ERROR);
        expect($member['id'])->toMatch('/\A[0-9a-f]{32}\z/');
        unset($member['id']);
        expect($member)->toBe($expected);
    }

    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class)
        ->and(count($executor->requests))->toBe(7);
})->with([0, 1, 2147483647]);

test('malformed settlement tuples cannot be mistaken for a definite replacement refusal', function (array $reply): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', $reply],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and(fn () => $delivery->retry(0))->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(6);
})->with([
    [[2]],
    [[2, 1]],
    [[1, 'not a refusal']],
    [['2', 'not an integer refusal']],
]);

test('a definite replacement refusal keeps a caller-owned delivery active until a confirmed settlement', function (): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', [2, 'The replacement destination refused the record.']],
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    try {
        $delivery->retry(0);
        test()->fail('Expected a definite replacement refusal.');
    } catch (TransportException $error) {
        expect($error->outcome)->toBe(OperationOutcome::NotApplied)
            ->and($error->getPrevious()->getMessage())->toBe('The replacement destination refused the record.');
    }

    expect(fn () => $receiver->receive())->toThrow(DeliveryStateException::class)
        ->and(count($executor->requests))->toBe(6);
    $delivery->acknowledge();
    $receiver->close();
    expect(count($executor->requests))->toBe(8);
});

test('pre-dispatch settlement validation preserves caller ownership for an explicit next attempt', function (string $operation): void {
    $failure = new InvalidArgumentException('Local Redis validation rejected settlement before dispatch.');
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', $failure],
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $settle = match ($operation) {
        'acknowledge' => fn () => $delivery->acknowledge(),
        'immediate retry' => fn () => $delivery->retry(0),
        'delayed retry' => fn () => $delivery->retry(1),
        'fail' => fn () => $delivery->fail(new FailureDetails(FailureReason::Rejected)),
    };
    $observed = null;
    try {
        $settle();
    } catch (TransportException $error) {
        $observed = $error;
    }
    expect($observed)->toBeInstanceOf(TransportException::class)
        ->and($observed->outcome)->toBe(OperationOutcome::NotApplied)
        ->and($observed->getPrevious())->toBe($failure)
        ->and(count($executor->requests))->toBe(6)
        ->and(fn () => $receiver->receive())->toThrow(DeliveryStateException::class);

    $settle();
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class)
        ->and(count($executor->requests))->toBe(7);
    $receiver->close();
    expect(count($executor->requests))->toBe(8);
})->with(['acknowledge', 'immediate retry', 'delayed retry', 'fail']);

test('closing a receiver revokes its active delivery without acknowledging work', function (): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $receiver->close();
    $receiver->close();
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class)
        ->and(fn () => $delivery->retry(-1))->toThrow(DeliveryStateException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(6)
        ->and($executor->requests[5][3])->toBe(['componenta:queue:{emails}:v1:stream']);
});

test('a full delayed promotion batch is accepted before the next reservation', function (): void {
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 1],
        ['XAUTOCLAIM', ['0-0', [], ['1-0']]],
        ['XREADGROUP', null],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec(), delayedBatchSize: 1))->receiver();
    expect($receiver->receive())->toBeNull();
    $receiver->close();
    expect(count($executor->requests))->toBe(5);
});

test('invalid deleted IDs and multi-entry or non-list replies are not idle polls', function (string $command, array $reply): void {
    $steps = [['XGROUP', 'OK'], ['EVAL', 0]];
    if ($command === 'XREADGROUP') {
        $steps[] = ['XAUTOCLAIM', ['0-0', [], []]];
    }
    $steps[] = [$command, $reply];
    $executor = new QueueRedisReplySequence($steps);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect(fn () => $receiver->receive())->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(count($steps));
})->with([
    ['XAUTOCLAIM', ['0-0', [], ['invalid']]],
    ['XAUTOCLAIM', ['0-0', [], 'invalid']],
    ['XAUTOCLAIM', ['0-0', [], [], []]],
    ['XAUTOCLAIM', ['cursor' => '0-0', 'entries' => []]],
    ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['0-0', ['key', 'value']]]]]],
    ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['1-0', ['key', 'value']], ['2-0', ['key', 'other']]]]]],
    ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['1-0', []]]]]],
    ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', [['1-0', [1, 'value']]]]]],
    ['XREADGROUP', [['componenta:queue:{emails}:v1:stream', []], ['other:stream', []]]],
]);

test('missing persisted counters are not silently converted to zero', function (string $field): void {
    $fields = queueDeliveryFields();
    unset($fields[$field]);
    $executor = new QueueRedisReplySequence(queueDeliveryReservation($fields, 1));
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect(fn () => $receiver->receive())->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(5);
})->with(['retry_count', 'delivery_offset', 'body_base64', 'headers']);

test('the highest valid delivery offset and a nonempty native count do not overflow', function (): void {
    $fields = array_replace(queueDeliveryFields(), [
        'retry_count' => '0',
        'delivery_offset' => (string) (PHP_INT_MAX - 2),
    ]);
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation($fields, 2),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec(), maxDeliveries: PHP_INT_MAX))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and($delivery->metadata()->deliveryCount)->toBe(PHP_INT_MAX);
    $delivery->acknowledge();
    $receiver->close();
});


test('consumer cleanup must confirm that no pending work was removed', function (mixed $reply): void {
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', null],
        ['EVAL', $reply],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect($receiver->receive())->toBeNull()
        ->and(fn () => $receiver->close())->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class);
    $receiver->close();
    expect(count($executor->requests))->toBe(5);
})->with([
    'unexpected removed pending entries' => [1],
    'invalid negative count' => [-1],
    'missing confirmation' => [null],
    'string count' => ['0'],
    'array count' => [[0]],
]);

test('only an exact replacement refusal tuple can preserve active delivery ownership', function (array $reply): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', $reply],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and(fn () => $delivery->retry(0))->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $delivery->acknowledge())->toThrow(IndeterminateOperationException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(6);
})->with([
    'trailing data' => [[2, 'Refusal.', 1]],
    'non-list reply' => [[0 => 2, 1 => 'Refusal.', 'extra' => 'unexpected']],
]);


test('a failed receive clock preserves its original error and permits an explicit zero-wait poll', function (): void {
    $failure = new RuntimeException('The monotonic source is unavailable.');
    $clock = new class ($failure) implements MonotonicClockInterface {
        public function __construct(private Throwable $failure)
        {
        }

        public function nowNanoseconds(): int|float
        {
            throw $this->failure;
        }
    };
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock);

    $observed = null;
    try {
        $receiver->receive(10);
    } catch (Throwable $error) {
        $observed = $error;
    }
    expect($observed)->toBe($failure)
        ->and($executor->requests)->toBe([]);

    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $delivery->acknowledge();
    $receiver->close();
    $receiver->close();
    expect(count($executor->requests))->toBe(7)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class);
});

test('a failed receive sleep preserves its original error and permits an explicit zero-wait poll', function (): void {
    $failure = new RuntimeException('The sleeper is unavailable.');
    $clock = new class () implements MonotonicClockInterface {
        private int $tick = 0;

        public function nowNanoseconds(): int|float
        {
            return $this->tick++;
        }
    };
    $sleeper = new class ($failure) implements SleeperInterface {
        public function __construct(private Throwable $failure)
        {
        }

        public function sleepMicroseconds(int $microseconds): void
        {
            throw $this->failure;
        }
    };
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', null],
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock, $sleeper);

    $observed = null;
    try {
        $receiver->receive(1);
    } catch (Throwable $error) {
        $observed = $error;
    }
    expect($observed)->toBe($failure)
        ->and(array_column($executor->requests, 0))->toBe(['XGROUP', 'EVAL', 'XAUTOCLAIM', 'XREADGROUP']);

    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $delivery->acknowledge();
    $receiver->close();
    $receiver->close();
    expect(count($executor->requests))->toBe(11)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class);
});

test('a clock failure after completed idle work preserves the original error and receiver', function (string $phase): void {
    $failure = new RuntimeException('The monotonic source became unavailable.');
    $manual = new ManualMonotonicClock();
    $clock = new class ($manual, $failure) implements MonotonicClockInterface {
        public bool $available = true;
        public bool $failureThrown = false;

        public function __construct(private ManualMonotonicClock $clock, private Throwable $failure)
        {
        }

        public function nowNanoseconds(): int|float
        {
            if (!$this->available) {
                $this->failureThrown = true;
                throw $this->failure;
            }

            // Progress also when the receiver chooses a zero-length pause.
            $this->clock->advance(100000);

            return $this->clock->nowNanoseconds();
        }
    };
    $sleeper = new class (new ManualSleeper($manual), static function () use ($clock, $phase): void {
        if ($phase === 'after successful sleep') {
            $clock->available = false;
        }
    }) implements SleeperInterface {
        public function __construct(private ManualSleeper $delegate, private Closure $completed)
        {
        }

        public function sleepMicroseconds(int $microseconds): void
        {
            $this->delegate->sleepMicroseconds($microseconds);
            if ($microseconds > 0) {
                ($this->completed)();
            }
        }
    };
    $executor = new class (static function () use ($clock, $phase): void {
        if ($phase === 'after empty poll') {
            $clock->available = false;
        }
    }) implements RedisExecutorInterface {
        public ?QueueRedisReplySequence $availableReplies = null;

        public function __construct(private Closure $emptyRead)
        {
        }

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            if ($this->availableReplies !== null) {
                return $this->availableReplies->execute($command, $arguments, $effect, $keys);
            }
            if ($command === 'XREADGROUP') {
                ($this->emptyRead)();

                return null;
            }

            return match ($command) {
                'XGROUP' => 'OK',
                'EVAL' => 0,
                'XAUTOCLAIM' => ['0-0', [], []],
                default => throw new LogicException('Unexpected Redis fixture command: ' . $command),
            };
        }
    };
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock, $sleeper);

    $observed = null;
    $result = null;
    try {
        $result = $receiver->receive(10);
    } catch (Throwable $error) {
        $observed = $error;
    }

    // Early null is permitted. If the external source actually threw,
    // that error must escape unchanged instead of becoming idle/unknown.
    expect($observed)->toBe($clock->failureThrown ? $failure : null)
        ->and($result)->toBeNull();

    // Work becomes available only after the first call, independently of
    // how many bounded idle polls or optional pauses that call performed.
    $executor->availableReplies = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and(queueDeliveryCodec()->decode($delivery->raw())->id)->toBe('test-operation');
    $delivery->acknowledge();
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class);
    $receiver->close();
    expect(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class);
})->with(['after empty poll', 'after successful sleep']);

test('a positive receive budget does not start another poll after the current I/O consumes that budget', function (): void {
    $clock = new ManualMonotonicClock(1_000_000_000);
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', static function () use ($clock): null {
            $clock->advance(30_000_000);

            return null;
        }],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock, new ManualSleeper($clock));
    expect($receiver->receive(10))->toBeNull()
        ->and(array_column($executor->requests, 0))->toBe(['XGROUP', 'EVAL', 'XAUTOCLAIM', 'XREADGROUP'])
        ->and($clock->nowNanoseconds())->toBe(1_030_000_000);
    $receiver->close();
    expect(count($executor->requests))->toBe(5);
});

test('positive receive pauses do not exceed the rounded remaining budget', function (int $remainingNanoseconds): void {
    $clock = new ManualMonotonicClock();
    $sleeper = new class (new ManualSleeper($clock)) implements SleeperInterface {
        public array $requestedMicroseconds = [];

        public function __construct(private ManualSleeper $delegate)
        {
        }

        public function sleepMicroseconds(int $microseconds): void
        {
            $this->requestedMicroseconds[] = $microseconds;
            $this->delegate->sleepMicroseconds($microseconds);
        }
    };
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', static function () use ($clock, $remainingNanoseconds): null {
            $clock->advance(1_000_000 - $remainingNanoseconds);

            return null;
        }],
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock, $sleeper);

    try {
        $delivery = $receiver->receive(1) ?? $receiver->receive();
        expect($delivery)->not->toBeNull();
        $delivery->acknowledge();
    } finally {
        $receiver->close();
    }

    // Early return and sleep(0) are permitted; bound only positive pauses.
    $positivePauses = array_filter(
        $sleeper->requestedMicroseconds,
        static fn (int $microseconds): bool => $microseconds > 0,
    );
    expect($positivePauses)->each->toBe(1);
})->with([
    '499 ns remaining after empty I/O' => [499],
    '1000 ns remaining after empty I/O' => [1000],
]);

test('a confirmed delivery returned after the polling deadline does not consult timing providers again', function (): void {
    $manual = new ManualMonotonicClock(1_000_000_000);
    $clock = new class ($manual) implements MonotonicClockInterface {
        public bool $available = true;

        public function __construct(private ManualMonotonicClock $clock)
        {
        }

        public function nowNanoseconds(): int|float
        {
            if (!$this->available) {
                throw new RuntimeException('The clock became unavailable after confirmation.');
            }

            return $this->clock->nowNanoseconds();
        }
    };
    $sleeper = new class () implements SleeperInterface {
        public function sleepMicroseconds(int $microseconds): void
        {
            throw new RuntimeException('No wait is needed after a confirmed delivery.');
        }
    };
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), static function () use ($manual, $clock): int {
            $manual->advance(11_000_000);
            $clock->available = false;

            return 1;
        }),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock, $sleeper);
    $delivery = $receiver->receive(10);
    expect($delivery)->not->toBeNull()
        ->and(count($executor->requests))->toBe(5)
        ->and($manual->nowNanoseconds())->toBe(1_011_000_000);
    $delivery->acknowledge();
    $receiver->close();
    expect(count($executor->requests))->toBe(7);
});

test('a later positive receive starts a fresh clock budget before any new Redis I/O', function (): void {
    $manual = new ManualMonotonicClock();
    $failure = new RuntimeException('The clock became unavailable between receives.');
    $clock = new class ($manual, $failure) implements MonotonicClockInterface {
        public bool $available = true;

        public function __construct(private ManualMonotonicClock $clock, private Throwable $failure)
        {
        }

        public function nowNanoseconds(): int|float
        {
            if (!$this->available) {
                throw $this->failure;
            }

            return $this->clock->nowNanoseconds();
        }
    };
    $executor = new QueueRedisReplySequence([
        ['XGROUP', 'OK'],
        ['EVAL', 0],
        ['XAUTOCLAIM', ['0-0', [], []]],
        ['XREADGROUP', static function () use ($manual): null {
            $manual->advance(10_000_000);

            return null;
        }],
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver($clock, new ManualSleeper($manual));
    expect($receiver->receive(10))->toBeNull()
        ->and($manual->nowNanoseconds())->toBe(10_000_000);
    $completedPoll = $executor->requests;
    $clock->available = false;

    $observed = null;
    try {
        $receiver->receive(10);
    } catch (Throwable $error) {
        $observed = $error;
    }
    expect($observed)->toBe($failure)
        ->and($executor->requests)->toBe($completedPoll);

    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $delivery->acknowledge();
    $receiver->close();
    expect(count($executor->requests))->toBe(11);
});

test('a short positive idle receive preserves the session for a later delivery', function (): void {
    $executor = new class () implements RedisExecutorInterface {
        public ?QueueRedisReplySequence $availableReplies = null;

        public function execute(string $command, array $arguments, RedisOperationEffect $effect, array $keys = []): string|int|array|null
        {
            if ($this->availableReplies !== null) {
                return $this->availableReplies->execute($command, $arguments, $effect, $keys);
            }

            return match ($command) {
                'XGROUP' => 'OK',
                'EVAL' => 0,
                'XAUTOCLAIM' => ['0-0', [], []],
                'XREADGROUP' => null,
                default => throw new LogicException('Unexpected Redis fixture command: ' . $command),
            };
        }
    };
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec()))->receiver();
    expect($receiver->receive(10))->toBeNull();

    $executor->availableReplies = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and(queueDeliveryCodec()->decode($delivery->raw())->body)->toBe("body\0\xff");
    $delivery->acknowledge();
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class);
    $receiver->close();
});

test('automatic failure capture preserves terminal classification and cannot expose or replay a reserved delivery', function (
    mixed $reply,
    string $expected,
): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', $reply],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec(), maxDeliveries: 1))->receiver();
    $observed = null;
    try {
        $receiver->receive();
    } catch (Throwable $error) {
        $observed = $error;
    }
    expect($observed)->toBeInstanceOf($expected);
    if ($reply instanceof Throwable) {
        expect($observed?->getPrevious())->toBe($reply);
    }
    expect(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(count($executor->requests))->toBe(6);
    $receiver->close();
    $receiver->close();
    expect(count($executor->requests))->toBe(7);
})->with([
    'lost ownership' => [0, DeliveryLostException::class],
    'unconfirmed outcome' => [null, IndeterminateOperationException::class],
    'unknown transport outcome' => [new RedisIndeterminateException('Reply lost.'), IndeterminateOperationException::class],
]);

test('acknowledgement submits the owned delivery and no replacement arguments', function (): void {
    $executor = new QueueRedisReplySequence([
        ...queueDeliveryReservation(queueDeliveryFields(), 1),
        ['EVAL', 1],
        ['EVAL', 0],
    ]);
    $receiver = (new RedisQueue($executor, 'emails', queueDeliveryCodec(), visibilityTimeoutMilliseconds: 1234))->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $consumer = $executor->requests[3][1][2];
    $delivery->acknowledge();
    $receiver->close();
    $request = $executor->requests[5];
    expect($request[0])->toBe('EVAL')
        ->and(array_slice($request[1], 1))->toBe([
            '2', 'componenta:queue:{emails}:v1:stream', 'componenta:queue:{emails}:v1:stream',
            'componenta-queue', '123-0', $consumer, '1234', 'ack',
        ])
        ->and($request[2])->toBe(RedisOperationEffect::MayMutate)
        ->and(count($executor->requests))->toBe(7);
});
