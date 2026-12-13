<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Integration\InMemory;

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\InMemory\InMemoryQueue;
use Componenta\Queue\Message;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\Tests\Support\FrozenClock;
use DateTimeImmutable;

beforeEach(function (): void {
    if (PHP_INT_SIZE < 8) {
        $this->markTestSkipped('The native timestamp fixture requires 64-bit PHP integers.');
    }
});

/** @return array{InMemoryQueue,FrozenClock,JsonMessageCodec} */
function queueAtNativeTimestamp(int $timestamp): array
{
    // Construct the genuine native instant without using a date string parser.
    $clock = new FrozenClock(DateTimeImmutable::createFromTimestamp($timestamp));
    $codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));

    return [new InMemoryQueue('jobs', $codec, $clock, 500, 3), $clock, $codec];
}

dataset('queue native timestamp boundaries', [
    // The target year -9999999 collides with PHP's parser sentinel.
    'native parser sentinel boundary' => [-315631655596801, -315631655596800, false],
    'ordinary epoch boundary' => [-1, 0, true],
]);

it('preserves a publication instant or rejects it without retaining the message id', function (int $start, int $target, bool $acceptanceRequired): void {
    [$queue, $clock, $codec] = queueAtNativeTimestamp($start);
    $publisher = $queue->publisher();
    $expected = new Message('same-id', new MessageType('example.process', 1), 'original');
    $rejected = false;
    try {
        $publisher->publish($expected, 1000);
    } catch (UnsupportedFeatureException) {
        $rejected = true;
    }
    if ($acceptanceRequired) {
        expect($rejected)->toBeFalse();
    }

    $receiver = $queue->receiver();
    expect($receiver->receive())->toBeNull();
    if ($rejected) {
        $clock->set(new DateTimeImmutable('2026-12-13T00:00:00+00:00'));
        $expected = new Message('same-id', new MessageType('example.process', 1), 'accepted');
        $publisher->publish($expected);
    } else {
        // A reconstruction that can represent this instant exactly is also valid.
        $clock->set(DateTimeImmutable::createFromTimestamp($start)->setMicrosecond(999999));
        expect($receiver->receive())->toBeNull();
        $clock->set(DateTimeImmutable::createFromTimestamp($target));
    }
    $delivery = $receiver->receive();
    $expectedRaw = $codec->encode($expected);

    expect($delivery)->not->toBeNull()
        ->and($delivery->raw()->body)->toBe($expectedRaw->body)
        ->and($delivery->raw()->headers->values)->toBe($expectedRaw->headers->values)
        ->and($delivery->metadata()->retryCount)->toBe(0)
        ->and($delivery->metadata()->deliveryCount)->toBe(1);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
    $receiver->close();
})->with('queue native timestamp boundaries');

it('preserves a retry instant or leaves the active delivery unchanged on rejection', function (int $start, int $target, bool $acceptanceRequired): void {
    [$queue, $clock, $codec] = queueAtNativeTimestamp($start);
    $message = new Message('retry-id', new MessageType('example.process', 1), "original\0\xff");
    $expectedRaw = $codec->encode($message);
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();

    $rejected = false;
    try {
        $delivery->retry(1000);
    } catch (UnsupportedFeatureException) {
        $rejected = true;
    }
    if ($acceptanceRequired) {
        expect($rejected)->toBeFalse();
    }

    if ($rejected) {
        $delivery->retry(0);
        $clock->set(new DateTimeImmutable('2026-12-13T00:00:00+00:00'));
    } else {
        $clock->set(DateTimeImmutable::createFromTimestamp($start)->setMicrosecond(999999));
        expect($receiver->receive())->toBeNull();
        $clock->set(DateTimeImmutable::createFromTimestamp($target));
    }

    $successor = $receiver->receive();
    expect($successor)->not->toBeNull()
        ->and($successor->raw()->body)->toBe($expectedRaw->body)
        ->and($successor->raw()->headers->values)->toBe($expectedRaw->headers->values)
        ->and($successor->metadata()->retryCount)->toBe(1)
        ->and($successor->metadata()->deliveryCount)->toBe(2);
    $successor->acknowledge();
    expect($receiver->receive())->toBeNull();
    $receiver->close();
})->with('queue native timestamp boundaries');

it('preserves the accepted lease expiry or retains the prior expiry on rejection', function (int $start, int $target, bool $acceptanceRequired): void {
    [$queue, $clock, $codec] = queueAtNativeTimestamp($start);
    $message = new Message('lease-id', new MessageType('example.process', 1), "original\0\xff");
    $expectedRaw = $codec->encode($message);
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $lease = $delivery->lease();
    expect($lease)->not->toBeNull();

    $renewed = null;
    try {
        $renewed = $lease->renew(1000);
    } catch (UnsupportedFeatureException) {
        // A rejected renewal must preserve the original 500 ms lease.
    }
    if ($acceptanceRequired) {
        expect($renewed)->not->toBeNull();
    }

    if ($renewed === null) {
        $beforeExpiry = DateTimeImmutable::createFromTimestamp($start)->setMicrosecond(499999);
        $expiry = DateTimeImmutable::createFromTimestamp($start)->setMicrosecond(500000);
    } else {
        expect($renewed->expiresAt->getTimestamp())->toBe($target)
            ->and($renewed->expiresAt->format('u'))->toBe('000000');
        $beforeExpiry = DateTimeImmutable::createFromTimestamp($start)->setMicrosecond(999999);
        $expiry = DateTimeImmutable::createFromTimestamp($target);
    }

    expect(fn () => $receiver->receive())->toThrow(DeliveryStateException::class);
    $contender = $queue->receiver();
    $clock->set($beforeExpiry);
    expect($contender->receive())->toBeNull();
    $clock->set($expiry);
    expect(fn () => $delivery->acknowledge())->toThrow(DeliveryLostException::class);

    $clock->set(new DateTimeImmutable('2026-12-13T00:00:00+00:00'));
    $recovered = $contender->receive();
    expect($recovered)->not->toBeNull()
        ->and($recovered->raw()->body)->toBe($expectedRaw->body)
        ->and($recovered->raw()->headers->values)->toBe($expectedRaw->headers->values)
        ->and($recovered->metadata()->retryCount)->toBe(0)
        ->and($recovered->metadata()->deliveryCount)->toBe(2);
    $recovered->acknowledge();
    expect($contender->receive())->toBeNull();
    $receiver->close();
    $contender->close();
})->with('queue native timestamp boundaries');
