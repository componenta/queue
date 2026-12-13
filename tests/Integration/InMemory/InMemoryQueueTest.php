<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Integration\InMemory;

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\CountAccuracy;
use Componenta\Queue\DeliveryInterface;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\FailureNotFoundException;
use Componenta\Queue\Exception\FailureStateConflictException;
use Componenta\Queue\Exception\MessageConflictException;
use Componenta\Queue\Exception\ReceiverClosedException;
use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;
use Componenta\Queue\Headers;
use Componenta\Queue\InMemory\InMemoryQueue;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\RawMessage;
use Componenta\Queue\Tests\Support\FrozenClock;
use DateTimeImmutable;

function message(string $id = 'message-1', string $body = 'payload', ?Headers $headers = null): Message
{
    return new Message($id, new MessageType('example.process', 1), $body, $headers ?? new Headers());
}

/** @return array{InMemoryQueue,FrozenClock,JsonMessageCodec} */
function queue(int $leaseMilliseconds = 1000, int $maxDeliveries = 3): array
{
    $clock = new FrozenClock(new DateTimeImmutable('2026-11-27T12:00:00.123456+00:00'));
    $codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));

    return [new InMemoryQueue('jobs', $codec, $clock, $leaseMilliseconds, $maxDeliveries), $clock, $codec];
}

it('shares queued work across independent receiver sessions and snapshots delivery metadata', function (): void {
    [$queue, $clock, $codec] = queue();
    $queue->publisher()->publish(message('first'));
    $queue->publisher()->publish(message('second'));
    $firstReceiver = $queue->receiver();
    $secondReceiver = $queue->receiver();

    $first = $firstReceiver->receive();
    $second = $secondReceiver->receive();

    expect($codec->decode($first->raw())->id)->toBe('first')
        ->and($codec->decode($second->raw())->id)->toBe('second')
        ->and($first->metadata()->source)->toBe('jobs')
        ->and($first->metadata()->retryCount)->toBe(0)
        ->and($first->metadata()->deliveryCount)->toBe(1)
        ->and($first->metadata()->countAccuracy)->toBe(CountAccuracy::Exact)
        ->and($first->metadata()->receivedAt)->toEqual($clock->now())
        ->and(fn () => $firstReceiver->receive())->toThrow(DeliveryStateException::class);

    $first->acknowledge();
    $second->acknowledge();

    expect($firstReceiver->receive())->toBeNull()->and($secondReceiver->receive())->toBeNull();
});

it('uses injected time for minimum eligibility and never executes work while publishing', function (): void {
    [$queue, $clock] = queue();
    $queue->publisher()->publish(message(), 500);
    $receiver = $queue->receiver();

    expect($receiver->receive(20))->toBeNull();
    $clock->advanceMilliseconds(499);
    expect($receiver->receive())->toBeNull();
    $clock->advanceMilliseconds(1);
    expect($receiver->receive())->toBeInstanceOf(DeliveryInterface::class);
});

it('retains publication deduplication after completion and compares original bytes and delay', function (): void {
    [$queue] = queue();
    $original = message(headers: new Headers(['x-b' => 'b', 'x-a' => 'a']));
    $queue->publisher()->publish($original);
    $queue->publisher()->publish(message(headers: new Headers(['x-a' => 'a', 'x-b' => 'b'])));
    $receiver = $queue->receiver();
    $receiver->receive()->acknowledge();

    $queue->publisher()->publish($original);

    expect($receiver->receive())->toBeNull()
        ->and(fn () => $queue->publisher()->publish(message(body: 'different')))->toThrow(MessageConflictException::class)
        ->and(fn () => $queue->publisher()->publish($original, 1))->toThrow(MessageConflictException::class);
});

it('does not share state between distinct queue objects with the same label', function (): void {
    [$first] = queue();
    [$second] = queue();
    $first->publisher()->publish(message());

    expect($second->receiver()->receive())->toBeNull()
        ->and($first->receiver()->receive())->toBeInstanceOf(DeliveryInterface::class);
});

it('invalidates settled delivery and retained renewal capabilities', function (): void {
    [$queue] = queue();
    $queue->publisher()->publish(message());
    $delivery = $queue->receiver()->receive();
    $lease = $delivery->lease();
    $delivery->acknowledge();

    expect($lease)->not->toBeInstanceOf(DeliveryInterface::class)
        ->and(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class)
        ->and(fn () => $delivery->retry(0))->toThrow(DeliveryStateException::class)
        ->and(fn () => $delivery->fail(new FailureDetails(FailureReason::Handler)))->toThrow(DeliveryStateException::class)
        ->and(fn () => $lease->renew(1000))->toThrow(DeliveryStateException::class);
});

it('closes locally without acknowledging and recovers after the lease expires', function (): void {
    [$queue, $clock] = queue();
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    $lease = $delivery->lease();
    $receiver->close();
    $receiver->close();

    expect(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and(fn () => $delivery->acknowledge())->toThrow(DeliveryStateException::class)
        ->and(fn () => $lease->renew(1000))->toThrow(DeliveryStateException::class)
        ->and($queue->receiver()->receive())->toBeNull();

    $clock->advanceMilliseconds(1000);
    expect($queue->receiver()->receive()->metadata()->deliveryCount)->toBe(2);
});

it('rejects every mutation at strict lease expiry and terminates that session', function (string $operation): void {
    [$queue, $clock] = queue();
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    $clock->advanceMilliseconds(1000);

    $mutate = match ($operation) {
        'acknowledge' => fn () => $delivery->acknowledge(),
        'retry' => fn () => $delivery->retry(0),
        'fail' => fn () => $delivery->fail(new FailureDetails(FailureReason::Handler)),
        'renew' => fn () => $delivery->lease()->renew(1000),
    };

    expect($mutate)->toThrow(DeliveryLostException::class)
        ->and(fn () => $receiver->receive())->toThrow(ReceiverClosedException::class)
        ->and($queue->receiver()->receive()->metadata()->deliveryCount)->toBe(2);
})->with(['acknowledge', 'retry', 'fail', 'renew']);

it('fences stale tokens after another session reclaims the work', function (): void {
    [$queue, $clock, $codec] = queue();
    $queue->publisher()->publish(message());
    $old = $queue->receiver()->receive();
    $oldLease = $old->lease();
    $clock->advanceMilliseconds(1000);
    $current = $queue->receiver()->receive();

    expect(fn () => $old->acknowledge())->toThrow(DeliveryLostException::class)
        ->and(fn () => $oldLease->renew(1000))->toThrow(DeliveryLostException::class)
        ->and($codec->decode($current->raw())->id)->toBe('message-1');

    $current->acknowledge();
    expect($queue->receiver()->receive())->toBeNull();
});

it('replaces the remaining lease from the current instant with microsecond precision', function (): void {
    [$queue, $clock] = queue();
    $queue->publisher()->publish(message());
    $delivery = $queue->receiver()->receive();
    $clock->advanceMilliseconds(600);

    $renewed = $delivery->lease()->renew(200);

    expect($renewed->expiresAt->format('Y-m-d\TH:i:s.uP'))->toBe('2026-11-27T12:00:00.923456+00:00');
    $clock->advanceMilliseconds(200);
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryLostException::class);
});

it('schedules retries without changing original bytes or counting them as native recovery', function (): void {
    [$queue, $clock] = queue();
    $original = message();
    $queue->publisher()->publish($original);
    $receiver = $queue->receiver();
    $first = $receiver->receive();
    $firstRaw = $first->raw();
    $firstMetadata = $first->metadata();
    $first->retry(200);
    $queue->publisher()->publish($original);

    expect($receiver->receive())->toBeNull()
        ->and(fn () => $queue->publisher()->publish($original, 200))->toThrow(MessageConflictException::class);
    $clock->advanceMilliseconds(200);
    $retried = $receiver->receive();

    expect($retried->raw())->toEqual($firstRaw)
        ->and($retried->metadata()->retryCount)->toBe(1)
        ->and($retried->metadata()->deliveryCount)->toBe(2)
        ->and($firstMetadata->retryCount)->toBe(0)
        ->and($firstMetadata->deliveryCount)->toBe(1);
});

it('rejects invalid operation arguments without losing the active delivery', function (): void {
    [$queue] = queue();
    expect(fn () => $queue->publisher()->publish(message(), -1))->toThrow(\InvalidArgumentException::class);
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();
    expect(fn () => $receiver->receive(-1))->toThrow(\InvalidArgumentException::class);
    $delivery = $receiver->receive();

    expect(fn () => $delivery->retry(-1))->toThrow(\InvalidArgumentException::class)
        ->and(fn () => $delivery->lease()->renew(0))->toThrow(\InvalidArgumentException::class);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
});

it('quarantines exhausted crash recovery with its last delivery counters', function (): void {
    [$queue, $clock] = queue(maxDeliveries: 1);
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();
    $receiver->receive();
    $receiver->close();
    $clock->advanceMilliseconds(1000);

    expect($queue->receiver()->receive())->toBeNull();
    $page = $queue->failures()->page(new FailureQuery(10));
    $failed = $queue->failures()->find($page->items[0]->failureId);

    expect($page->items)->toHaveCount(1)
        ->and($failed->details->reason)->toBe(FailureReason::DeliveryLimit)
        ->and($failed->metadata->deliveryCount)->toBe(1)
        ->and($failed->metadata->retryCount)->toBe(0)
        ->and($failed->summary->status)->toBe(FailureStatus::Pending);
});

it('bounds maintenance work and continues recovery in later polls', function (): void {
    [$queue, $clock] = queue(maxDeliveries: 1);
    for ($index = 0; $index < 65; ++$index) {
        $queue->publisher()->publish(message('message-'.$index));
    }
    $claimed = 0;
    for ($index = 0; $index < 65; ++$index) {
        $receiver = $queue->receiver();
        if ($receiver->receive() !== null) {
            ++$claimed;
        }
        $receiver->close();
    }
    expect($claimed)->toBe(65);
    $clock->advanceMilliseconds(1000);

    $queue->receiver()->receive();
    $firstCount = count($queue->failures()->page(new FailureQuery(100))->items);
    expect($firstCount)->toBeGreaterThan(0)->toBeLessThan(65);
    $queue->receiver()->receive();
    expect($queue->failures()->page(new FailureQuery(100))->items)->toHaveCount(65);
});

it('provides scoped keyset pages and immutable failed-message snapshots', function (): void {
    [$queue] = queue();
    for ($index = 1; $index <= 3; ++$index) {
        $queue->publisher()->publish(message('message-'.$index, 'body-'.$index));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }

    $first = $queue->failures()->page(new FailureQuery(1, status: FailureStatus::Pending));
    $second = $queue->failures()->page(new FailureQuery(2, $first->nextCursor, FailureStatus::Pending));
    $failed = $queue->failures()->find($first->items[0]->failureId);

    expect($first->items)->toHaveCount(1)
        ->and($first->items[0]->messageId)->toBe('message-1')
        ->and(array_map(fn ($item) => $item->messageId, $second->items))->toBe(['message-2', 'message-3'])
        ->and($second->nextCursor)->toBeNull()
        ->and(array_keys(get_object_vars($first->items[0])))->not->toContain('raw', 'body');

    $queue->failures()->discard($failed->summary->failureId);
    expect($failed->summary->status)->toBe(FailureStatus::Pending)
        ->and($queue->failures()->find($failed->summary->failureId)->summary->status)->toBe(FailureStatus::Discarded)
        ->and(fn () => $queue->failures()->page(new FailureQuery(1, $first->nextCursor)))
        ->toThrow(\InvalidArgumentException::class);

    [$other] = queue();
    expect(fn () => $other->failures()->page(new FailureQuery(1, $first->nextCursor, FailureStatus::Pending)))
        ->toThrow(\InvalidArgumentException::class)
        ->and(fn () => $queue->failures()->page(new FailureQuery(1, 'invalid-cursor')))
        ->toThrow(\InvalidArgumentException::class);
});

it('continues live pending pages after returned and unreturned failures are discarded', function (): void {
    [$queue] = queue();
    $receiver = $queue->receiver();
    try {
        foreach (['page-a', 'page-b', 'page-c', 'page-d'] as $id) {
            $queue->publisher()->publish(message($id));
            $delivery = $receiver->receive();
            expect($delivery)->not->toBeNull();
            $delivery->fail(new FailureDetails(FailureReason::Handler));
        }
    } finally {
        $receiver->close();
    }

    $store = $queue->failures();
    $failureIds = [];
    foreach ($store->page(new FailureQuery(4, status: FailureStatus::Pending))->items as $item) {
        $failureIds[$item->messageId] = $item->failureId;
    }
    expect(array_keys($failureIds))->toBe(['page-a', 'page-b', 'page-c', 'page-d']);

    $first = $store->page(new FailureQuery(1, status: FailureStatus::Pending));
    expect(array_map(fn ($item) => $item->messageId, $first->items))->toBe(['page-a'])
        ->and($first->nextCursor)->not->toBeNull();

    $store->discard($failureIds['page-a']);
    $store->discard($failureIds['page-b']);
    expect($store->find($failureIds['page-a'])?->summary->status)->toBe(FailureStatus::Discarded)
        ->and($store->find($failureIds['page-b'])?->summary->status)->toBe(FailureStatus::Discarded);

    $continuation = $store->page(new FailureQuery(2, $first->nextCursor, FailureStatus::Pending));
    expect(array_map(fn ($item) => $item->messageId, $continuation->items))->toBe(['page-c', 'page-d']);
});

it('redrives one new generation idempotently and never resurrects older failure history', function (): void {
    [$queue, $clock] = queue();
    $queue->publisher()->publish(message());
    $first = $queue->receiver()->receive();
    $originalRaw = $first->raw();
    $first->fail(new FailureDetails(FailureReason::Handler));
    $failureId = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $queue->failures()->redrive($failureId, 100);
    $queue->failures()->redrive($failureId, 100);

    expect($queue->receiver()->receive())->toBeNull()
        ->and(fn () => $queue->failures()->redrive($failureId, 101))->toThrow(FailureStateConflictException::class)
        ->and(fn () => $queue->failures()->discard($failureId))->toThrow(FailureStateConflictException::class);

    $clock->advanceMilliseconds(100);
    $new = $queue->receiver()->receive();
    expect($new->raw())->toEqual($originalRaw)
        ->and($new->metadata()->retryCount)->toBe(0)
        ->and($new->metadata()->deliveryCount)->toBe(1);
    $new->fail(new FailureDetails(FailureReason::Handler));
    $queue->failures()->redrive($failureId, 100);

    expect($queue->receiver()->receive())->toBeNull()
        ->and($queue->failures()->page(new FailureQuery(10, status: FailureStatus::Pending))->items)->toHaveCount(1)
        ->and($queue->failures()->find($failureId)->summary->status)->toBe(FailureStatus::Redriven);
});

it('discards without allowing redrive or publication to restart retained work', function (): void {
    [$queue] = queue();
    $queue->publisher()->publish(message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Rejected));
    $failureId = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $queue->failures()->discard($failureId);
    $queue->failures()->discard($failureId);
    $queue->publisher()->publish(message());

    expect($queue->receiver()->receive())->toBeNull()
        ->and(fn () => $queue->failures()->redrive($failureId))->toThrow(FailureStateConflictException::class)
        ->and($queue->failures()->find('missing'))->toBeNull()
        ->and(fn () => $queue->failures()->redrive('missing'))->toThrow(FailureNotFoundException::class)
        ->and(fn () => $queue->failures()->discard('missing'))->toThrow(FailureNotFoundException::class);
});

it('preserves malformed raw bytes through failure capture and redrive without decoding', function (): void {
    $corrupt = new RawMessage("{broken\xff", new Headers(['x-native' => 'preserved']));
    $codec = new class ($corrupt) implements MessageCodecInterface {
        public function __construct(private readonly RawMessage $raw)
        {
        }
        public function encode(Message $message): RawMessage
        {
            return $this->raw;
        }
        public function decode(RawMessage $message): Message
        {
            throw new \LogicException('Transport must not decode.');
        }
    };
    $clock = new FrozenClock(new DateTimeImmutable('2026-11-27T12:00:00+00:00'));
    $queue = new InMemoryQueue('jobs', $codec, $clock, 1000, 3);
    $queue->publisher()->publish(message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Decode));
    $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;

    expect($queue->failures()->find($id)->raw)->toEqual($corrupt);
    $queue->failures()->redrive($id);
    expect($queue->receiver()->receive()->raw())->toEqual($corrupt);
});

it('rejects unusable adapter configuration', function (string $name, int $lease, int $deliveries): void {
    [, $clock, $codec] = queue();

    expect(fn () => new InMemoryQueue($name, $codec, $clock, $lease, $deliveries))
        ->toThrow(\InvalidArgumentException::class);
})->with([
    'empty source' => ['', 1000, 3],
    'control source' => ["jobs\n", 1000, 3],
    'invalid UTF-8 source' => ["jobs\xff", 1000, 3],
    'zero lease' => ['jobs', 0, 3],
    'negative lease' => ['jobs', -1, 3],
    'zero delivery budget' => ['jobs', 1000, 0],
]);

it('rejects timestamp overflow before reserving the message', function (): void {
    [, , $codec] = queue();
    $clock = new FrozenClock(new DateTimeImmutable('@'.PHP_INT_MAX));
    $queue = new InMemoryQueue('jobs', $codec, $clock, 1000, 3);
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();

    expect(fn () => $receiver->receive())->toThrow(UnsupportedFeatureException::class);
    $clock->set(new DateTimeImmutable('2026-11-27T12:00:00+00:00'));
    $queue->publisher()->publish(message('second'));
    expect($receiver->receive()->metadata()->deliveryCount)->toBe(1);
});

it('continues across sparse status matches without omitting or repeating later failures', function (): void {
    [$queue] = queue();
    $store = $queue->failures();
    for ($index = 1; $index <= 41; ++$index) {
        $queue->publisher()->publish(message('page-'.$index));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }
    $all = $store->page(new FailureQuery(100))->items;
    foreach ($all as $index => $item) {
        if ($index % 5 !== 0) {
            $store->discard($item->failureId);
        }
    }

    $cursor = null;
    $observed = [];
    do {
        $page = $store->page(new FailureQuery(2, $cursor, FailureStatus::Pending));
        foreach ($page->items as $item) {
            $observed[] = $item->messageId;
        }
        $cursor = $page->nextCursor;
    } while ($cursor !== null && count($observed) <= count($all));

    expect($observed)->toBe(['page-1', 'page-6', 'page-11', 'page-16', 'page-21', 'page-26', 'page-31', 'page-36', 'page-41'])
        ->and($cursor)->toBeNull();
});

it('compares raw transport headers independently of their insertion order', function (): void {
    $codec = new class () implements MessageCodecInterface {
        public function encode(Message $message): RawMessage
        {
            return new RawMessage($message->body, $message->headers);
        }

        public function decode(RawMessage $message): Message
        {
            throw new \LogicException('The publication comparison does not decode.');
        }
    };
    $clock = new FrozenClock(new DateTimeImmutable('2026-11-27T12:00:00Z'));
    $queue = new InMemoryQueue('jobs', $codec, $clock, 1, 1);
    $first = message('raw-headers', 'same', new Headers(['a' => '1', 'b' => '2']));
    $reordered = message('raw-headers', 'same', new Headers(['b' => '2', 'a' => '1']));
    $changed = message('raw-headers', 'same', new Headers(['a' => '1', 'b' => '3']));

    $queue->publisher()->publish($first);
    $queue->publisher()->publish($reordered);
    expect(fn () => $queue->publisher()->publish($changed))->toThrow(MessageConflictException::class);
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    expect($delivery->raw()->headers->values)->toBe($first->headers->values);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
});

it('rejects a negative redrive delay and keeps the failed generation recoverable', function (): void {
    [$queue] = queue();
    $queue->publisher()->publish(message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $store = $queue->failures();
    $id = $store->page(new FailureQuery(1))->items[0]->failureId;

    expect(fn () => $store->redrive($id, -1))->toThrow(\InvalidArgumentException::class)
        ->and($store->find($id)->summary->status)->toBe(FailureStatus::Pending)
        ->and($queue->receiver()->receive())->toBeNull();
    $store->redrive($id, 0);
    $delivery = $queue->receiver()->receive();
    expect($delivery)->not->toBeNull()->and($delivery->metadata()->deliveryCount)->toBe(1);
    $delivery->acknowledge();
});

it('rejects tampered failure-page cursors without invalidating the authentic continuation', function (): void {
    [$queue] = queue();
    $store = $queue->failures();
    foreach (['first', 'second'] as $id) {
        $queue->publisher()->publish(message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }
    $first = $store->page(new FailureQuery(1));
    $cursor = $first->nextCursor;
    expect($cursor)->not->toBeNull();
    $tampered = ($cursor[0] === 'A' ? 'B' : 'A') . substr($cursor, 1);
    foreach ([$tampered, $cursor . '.', str_repeat('a', 513)] as $invalid) {
        expect(fn () => $store->page(new FailureQuery(1, $invalid)))->toThrow(\InvalidArgumentException::class);
    }
    $second = $store->page(new FailureQuery(1, $cursor));
    expect($second->items[0]->messageId)->toBe('second')->and($second->nextCursor)->toBeNull();
});

it('never resurrects acknowledged or discarded messages when the original lease expires', function (bool $discarded): void {
    [$queue, $clock] = queue(leaseMilliseconds: 1, maxDeliveries: 3);
    $message = message('terminal');
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    if ($discarded) {
        $delivery->fail(new FailureDetails(FailureReason::Handler));
        $store = $queue->failures();
        $id = $store->page(new FailureQuery(1))->items[0]->failureId;
        $store->discard($id);
    } else {
        $delivery->acknowledge();
    }
    $receiver->close();
    $clock->advanceMilliseconds(10_000);
    $queue->publisher()->publish($message);
    $queue->publisher()->publish(message('control'));
    $other = $queue->receiver();
    $next = $other->receive();
    expect($next)->not->toBeNull()->and($next->metadata()->deliveryCount)->toBe(1);
    expect($next->raw()->body)->not->toBe($delivery->raw()->body);
    $next->acknowledge();
    expect($other->receive())->toBeNull();
})->with([false, true]);

it('preserves local state error precedence for expired or settled capabilities with invalid durations', function (bool $lost): void {
    [$queue, $clock] = queue(leaseMilliseconds: 1);
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    if ($lost) {
        $clock->advanceMilliseconds(1);
        expect(fn () => $delivery->acknowledge())->toThrow(DeliveryLostException::class);
    } else {
        $delivery->acknowledge();
    }
    $error = $lost ? DeliveryLostException::class : DeliveryStateException::class;
    expect(fn () => $delivery->retry(-1))->toThrow($error)
        ->and(fn () => $delivery->lease()->renew(0))->toThrow($error);
})->with([false, true]);

it('accepts a one-millisecond renewal and fences the delivery at its exact replacement expiry', function (): void {
    [$queue, $clock] = queue(leaseMilliseconds: 1000);
    $queue->publisher()->publish(message());
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    $expected = $clock->now()->modify('+1 millisecond');
    expect($delivery->lease()->renew(1)->expiresAt)->toEqual($expected);
    $clock->advanceMilliseconds(1);
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryLostException::class);
    $recovered = $queue->receiver()->receive();
    expect($recovered->metadata()->deliveryCount)->toBe(2);
    $recovered->acknowledge();
});

it('does not allow live memory transport capabilities to become detached copies', function (): void {
    [$queue, $clock] = queue();
    $message = message('copy-boundary');
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    $lease = $delivery->lease();

    foreach ([$receiver, $delivery, $lease] as $capability) {
        expect(fn () => clone $capability)->toThrow(\Error::class)
            ->and(fn () => serialize($capability))->toThrow(\LogicException::class);
        $class = $capability::class;
        $wire = sprintf('O:%d:"%s":0:{}', strlen($class), $class);
        expect(fn () => unserialize($wire))->toThrow(\LogicException::class);
    }

    // Indirect serialization must not copy the ledger or its cursor identity either.
    foreach ([$queue, $queue->publisher(), $queue->failures()] as $port) {
        expect(fn () => serialize($port))->toThrow(\LogicException::class);
    }
    expect($lease->renew(1000)->expiresAt)->toEqual($clock->now()->modify('+1 second'));
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
    $queue->publisher()->publish($message);
    expect($receiver->receive())->toBeNull();

    // Immutable data remains ordinary data and is not subject to the restriction.
    expect(unserialize(serialize($message)))->toEqual($message);
});

it('validates negative durations before invoking codecs, clocks or failure lookups', function (): void {
    $clock = new class () implements \Psr\Clock\ClockInterface {
        public int $calls = 0;
        public function now(): DateTimeImmutable
        {
            ++$this->calls;
            return new DateTimeImmutable('2026-01-01T00:00:00Z');
        }
    };
    $codec = new class () implements MessageCodecInterface {
        public int $calls = 0;
        public function encode(Message $message): RawMessage
        {
            ++$this->calls;
            return new RawMessage($message->body);
        }

        public function decode(RawMessage $message): Message
        {
            throw new \LogicException('Unexpected decode.');
        }
    };
    $queue = new InMemoryQueue('jobs', $codec, $clock, 1000, 3);
    $publisher = $queue->publisher();
    $receiver = $queue->receiver();
    $store = $queue->failures();
    expect(fn () => $publisher->publish(message(), -1))->toThrow(\InvalidArgumentException::class)
        ->and($codec->calls)->toBe(0)
        ->and($clock->calls)->toBe(0)
        ->and(fn () => $store->redrive('absent', -1))->toThrow(\InvalidArgumentException::class);

    $publisher->publish(message());
    $delivery = $receiver->receive();
    $calls = $clock->calls;
    expect(fn () => $delivery->retry(-1))->toThrow(\InvalidArgumentException::class)
        ->and($clock->calls)->toBe($calls);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
});

it('does not duplicate candidate slots on retry or hide ready work behind the poll budget', function (): void {
    [$queue, $clock, $codec] = queue(maxDeliveries: 3);
    $publisher = $queue->publisher();
    $receiver = $queue->receiver();
    $publisher->publish(message('retried'));
    $first = $receiver->receive();
    expect($codec->decode($first->raw())->id)->toBe('retried');
    $first->retry(0);

    // Exactly 63 future slots precede the next ready message. A duplicate
    // slot for the retried message would use up the 64-candidate budget.
    foreach (range(1, 63) as $index) {
        $publisher->publish(message('future-'.$index), 10_000);
    }
    $publisher->publish(message('ready'));
    $retried = $receiver->receive();
    expect($codec->decode($retried->raw())->id)->toBe('retried')
        ->and($retried->metadata()->retryCount)->toBe(1)
        ->and($retried->metadata()->deliveryCount)->toBe(2);
    $retried->acknowledge();
    $ready = $receiver->receive();
    expect($ready)->not->toBeNull()->and($codec->decode($ready->raw())->id)->toBe('ready');
    $ready->acknowledge();

    $clock->advanceMilliseconds(10_000);
    $observed = [];
    // Terminal slots may still occupy part of one bounded poll. Keep a
    // finite test budget and verify that every future message is delivered.
    for ($poll = 0; $poll < 70 && count($observed) < 63; ++$poll) {
        $delivery = $receiver->receive();
        if ($delivery !== null) {
            $observed[] = $codec->decode($delivery->raw())->id;
            $delivery->acknowledge();
        }
    }
    expect($observed)->toHaveCount(63)->and(array_unique($observed))->toHaveCount(63)
        ->and($receiver->receive())->toBeNull();
});


it('uses the entire documented candidate budget but never reserves beyond one bounded poll', function (): void {
    [$queue, $clock, $codec] = queue();
    $publisher = $queue->publisher();
    $receiver = $queue->receiver();
    for ($i = 1; $i <= 64; ++$i) {
        $publisher->publish(message('future-' . $i), 1000);
    }
    $publisher->publish(message('ready'));
    expect($receiver->receive())->toBeNull();

    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and($codec->decode($delivery->raw())->id)->toBe('ready');
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();

    $clock->advanceMilliseconds(1000);
    $ids = [];
    for ($i = 0; $i < 66; ++$i) {
        $delivery = $receiver->receive();
        if ($delivery !== null) {
            $ids[] = $codec->decode($delivery->raw())->id;
            $delivery->acknowledge();
        }
    }

    sort($ids, SORT_STRING);
    $expected = array_map(static fn (int $i): string => 'future-' . $i, range(1, 64));
    sort($expected, SORT_STRING);
    expect($ids)->toBe($expected)
        ->and($receiver->receive())->toBeNull();
});

it('a positive in-memory wait does not advance the configured clock or reserve future work early', function (): void {
    [$queue, $clock, $codec] = queue();
    $now = $clock->now();
    $queue->publisher()->publish(message('future'), 1);
    $receiver = $queue->receiver();
    expect($receiver->receive(1000))->toBeNull()
        ->and($clock->now())->toEqual($now);
    $clock->advanceMilliseconds(1);
    $delivery = $receiver->receive(1);
    expect($delivery)->not->toBeNull()
        ->and($codec->decode($delivery->raw())->id)->toBe('future')
        ->and($delivery->metadata()->deliveryCount)->toBe(1);
    $delivery->acknowledge();
    $receiver->close();
});
