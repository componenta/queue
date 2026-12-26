<?php

declare(strict_types=1);

use Componenta\Queue\CountAccuracy;
use Componenta\Queue\DeliveryMetadata;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailurePage;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;
use Componenta\Queue\FailureSummary;
use Componenta\Queue\LeaseSnapshot;

function queueDateValueProjection(object $value, string $dateProperty): array
{
    $fields = get_object_vars($value);
    $date = $fields[$dateProperty];
    $fields[$dateProperty] = [
        'timestamp' => $date->format('U.u'),
        'timezone' => $date->getTimezone()->getName(),
    ];
    ksort($fields);

    return $fields;
}

dataset('queue date values', [
    'delivery metadata' => [
        static fn (DateTimeImmutable $date): DeliveryMetadata => new DeliveryMetadata('jobs', 2, 3, CountAccuracy::Exact, $date),
        'receivedAt',
        ['source' => 'jobs', 'retryCount' => 2, 'deliveryCount' => 3, 'countAccuracy' => CountAccuracy::Exact],
        ['source' => 'other', 'retryCount' => 3, 'deliveryCount' => 4, 'countAccuracy' => CountAccuracy::Approximate],
    ],
    'lease snapshot' => [
        static fn (DateTimeImmutable $date): LeaseSnapshot => new LeaseSnapshot($date),
        'expiresAt',
        [],
        [],
    ],
    'failure summary' => [
        static fn (DateTimeImmutable $date): FailureSummary => new FailureSummary('f1', 'jobs', 'm1', $date, FailureReason::Handler, FailureStatus::Pending),
        'failedAt',
        ['failureId' => 'f1', 'source' => 'jobs', 'messageId' => 'm1', 'reason' => FailureReason::Handler, 'status' => FailureStatus::Pending],
        ['failureId' => 'f2', 'source' => 'other', 'messageId' => 'm2', 'reason' => FailureReason::Rejected, 'status' => FailureStatus::Discarded],
    ],
]);

it('rejects inconsistent or invalid delivery counters', function (int $retry, ?int $deliveries, string $accuracy): void {
    expect(fn () => new DeliveryMetadata('jobs', $retry, $deliveries, CountAccuracy::from($accuracy), new DateTimeImmutable()))
        ->toThrow(InvalidArgumentException::class);
})->with([
    'negative retries' => [-1, 1, 'exact'],
    'zero exact deliveries' => [0, 0, 'exact'],
    'negative approximate deliveries' => [0, -1, 'approximate'],
    'missing exact count' => [0, null, 'exact'],
    'missing approximate count' => [0, null, 'approximate'],
    'unknown with count' => [0, 1, 'unknown'],
]);

it('copies date values instead of retaining a mutable subclass', function (): void {
    $date = new class ('2026-11-27T12:00:00+02:00') extends DateTimeImmutable {
        public string $mutableProperty = 'before';
    };
    $metadata = new DeliveryMetadata('jobs', 0, null, CountAccuracy::Unknown, $date);
    $lease = new LeaseSnapshot($date);
    $date->mutableProperty = 'after';
    expect($metadata->receivedAt)->not->toBe($date)
        ->and($metadata->receivedAt::class)->toBe(DateTimeImmutable::class)
        ->and($metadata->receivedAt->format('c'))->toBe('2026-11-27T12:00:00+02:00')
        ->and($lease->expiresAt)->not->toBe($date);
});

it('preserves date snapshots when the caller reinitializes the original input date', function (
    Closure $make,
    string $dateProperty,
): void {
    $date = new DateTimeImmutable('2026-11-27T12:34:56.123456', new DateTimeZone('Europe/Berlin'));
    $value = $make($date);

    $date->__construct('2030-01-02T03:04:05.654321', new DateTimeZone('UTC'));

    expect($value->{$dateProperty}->format('Y-m-d\\TH:i:s.uP e'))
        ->toBe('2026-11-27T12:34:56.123456+01:00 Europe/Berlin');
})->with('queue date values');

it('preserves lease expiry precision and timezone after a caller reinitializes the returned date', function (): void {
    $expiry = new DateTimeImmutable('2026-11-27T12:34:56.123456', new DateTimeZone('Europe/Berlin'));
    $originalTimestamp = $expiry->format('U.u');
    $lease = new LeaseSnapshot($expiry);
    $date = $lease->expiresAt;

    $date->__construct('2030-01-02T03:04:05.654321+00:00');

    expect($lease->expiresAt->format('U.u'))->toBe($originalTimestamp)
        ->and($lease->expiresAt->getTimezone()->getName())->toBe('Europe/Berlin');
});

it('preserves failure timestamp precision and timezone after a caller reinitializes the returned date', function (): void {
    $failedAt = new DateTimeImmutable('2026-11-27T12:34:56.123456', new DateTimeZone('Europe/Berlin'));
    $originalTimestamp = $failedAt->format('U.u');
    $summary = new FailureSummary('f1', 'jobs', 'm1', $failedAt, FailureReason::Handler, FailureStatus::Pending);
    $date = $summary->failedAt;

    $date->__construct('2030-01-02T03:04:05.654321+00:00');

    expect($summary->failedAt->format('U.u'))->toBe($originalTimestamp)
        ->and($summary->failedAt->getTimezone()->getName())->toBe('Europe/Berlin');
});

it('preserves immutable date value fields through cloning and native serialization', function (
    Closure $make,
    string $dateProperty,
    array $fields,
    array $replacementFields,
    string $copyMethod,
): void {
    $date = new DateTimeImmutable('2026-11-27T12:34:56.123456', new DateTimeZone('Europe/Berlin'));
    $expected = $fields + [$dateProperty => ['timestamp' => $date->format('U.u'), 'timezone' => 'Europe/Berlin']];
    ksort($expected);
    $value = $make($date);
    $copy = $copyMethod === 'clone' ? clone $value : unserialize(serialize($value));

    expect(queueDateValueProjection($copy, $dateProperty))->toBe($expected);
    $returnedDate = $copy->{$dateProperty};
    $returnedDate->__construct('2030-01-02T03:04:05.654321+00:00');

    expect(queueDateValueProjection($copy, $dateProperty))->toBe($expected)
        ->and(queueDateValueProjection($value, $dateProperty))->toBe($expected);
})->with('queue date values')->with(['clone', 'native serialization']);

it('preserves date value public names and data in PHP and decoded JSON projections', function (
    Closure $make,
    string $dateProperty,
    array $fields,
    array $replacementFields,
): void {
    $date = new DateTimeImmutable('2026-11-27T12:34:56.123456', new DateTimeZone('Europe/Berlin'));
    $value = $make($date);
    $expected = $fields + [$dateProperty => ['timestamp' => $date->format('U.u'), 'timezone' => 'Europe/Berlin']];
    ksort($expected);
    $expectedJson = array_map(static fn (mixed $field): mixed => $field instanceof BackedEnum ? $field->value : $field, $fields);
    $expectedJson[$dateProperty] = ['date' => '2026-11-27 12:34:56.123456', 'timezone_type' => 3, 'timezone' => 'Europe/Berlin'];
    $decoded = json_decode(json_encode($value, JSON_THROW_ON_ERROR), true, flags: JSON_THROW_ON_ERROR);
    ksort($expectedJson[$dateProperty]);
    ksort($decoded[$dateProperty]);
    ksort($expectedJson);
    ksort($decoded);

    expect(queueDateValueProjection($value, $dateProperty))->toBe($expected)
        ->and($decoded)->toBe($expectedJson);
})->with('queue date values');

it('rejects public writes and preserves date value snapshots on constructor reentry', function (
    Closure $make,
    string $dateProperty,
    array $fields,
    array $replacementFields,
): void {
    $date = new DateTimeImmutable('2026-11-27T12:34:56.123456', new DateTimeZone('Europe/Berlin'));
    $expected = $fields + [$dateProperty => ['timestamp' => $date->format('U.u'), 'timezone' => 'Europe/Berlin']];
    ksort($expected);
    $value = $make($date);
    $replacementDate = new DateTimeImmutable('2030-01-02T03:04:05.654321+00:00');
    foreach ([$dateProperty => $replacementDate, ...$replacementFields] as $name => $replacement) {
        expect(function () use ($value, $name, $replacement): void {
            $value->{$name} = $replacement;
        })->toThrow(Error::class);
        expect(queueDateValueProjection($value, $dateProperty))->toBe($expected);
    }
    try {
        $value->extra = 'new field';
        $this->fail('Expected dynamic property assignment to fail.');
    } catch (Error $error) {
        expect($error->getMessage())->toBe('Cannot write property ' . $value::class . '::$extra.');
    }
    expect(queueDateValueProjection($value, $dateProperty))->toBe($expected);
    expect(function () use ($value, $dateProperty): void {
        unset($value->{$dateProperty});
    })->toThrow(Error::class);
    expect(queueDateValueProjection($value, $dateProperty))->toBe($expected);

    try {
        $value->__construct(...[$dateProperty => $replacementDate, ...$replacementFields]);
    } catch (Error) {
        // Reentry may reject the write or leave the existing snapshot unchanged.
    }
    expect(queueDateValueProjection($value, $dateProperty))->toBe($expected);
})->with('queue date values');

it('takes a failure page snapshot even when the input contains references', function (): void {
    $item = new FailureSummary('f1', 'jobs', 'm1', new DateTimeImmutable(), FailureReason::Handler, FailureStatus::Pending);
    $page = new FailurePage([&$item], 'cursor');
    $item = new FailureSummary('f2', 'jobs', 'm2', new DateTimeImmutable(), FailureReason::Handler, FailureStatus::Discarded);
    expect($page->items[0]->failureId)->toBe('f1');
});

it('validates a bounded failure query and diagnostics', function (): void {
    expect(fn () => new FailureQuery(0))->toThrow(InvalidArgumentException::class)
        ->and(fn () => new FailureQuery(1, ''))->toThrow(InvalidArgumentException::class)
        ->and(fn () => new FailureDetails(FailureReason::Handler, str_repeat('x', 256)))->toThrow(InvalidArgumentException::class)
        ->and(fn () => new FailureDetails(FailureReason::Handler, null, str_repeat('x', 2049)))->toThrow(InvalidArgumentException::class)
        ->and(fn () => new FailureDetails(FailureReason::Handler, null, "bad\xFF"))->toThrow(InvalidArgumentException::class);
});

it('validates source labels without narrowing valid Unicode or numeric labels', function (): void {
    $time = new DateTimeImmutable();
    foreach (['', "invalid\xff", "line\nbreak", "zero\0byte", "\u{0085}"] as $source) {
        expect(fn () => new DeliveryMetadata($source, 0, 1, CountAccuracy::Exact, $time))->toThrow(InvalidArgumentException::class);
    }
    foreach (['0', 'очередь', 'jobs'] as $source) {
        expect((new DeliveryMetadata($source, 0, 1, CountAccuracy::Exact, $time))->source)->toBe($source);
    }
});

it('rejects invalid failure identifiers and pages at their public value boundaries', function (): void {
    $time = new DateTimeImmutable();
    foreach ([['', 'jobs', 'm1'], ['f1', '', 'm1'], ['f1', 'jobs', '']] as [$id, $source, $message]) {
        expect(fn () => new FailureSummary($id, $source, $message, $time, FailureReason::Handler, FailureStatus::Pending))
            ->toThrow(InvalidArgumentException::class);
    }
    $summary = new FailureSummary('0', '0', null, $time, FailureReason::Decode, FailureStatus::Pending);
    expect($summary->messageId)->toBeNull()
        ->and($summary->failureId)->toBe('0')
        ->and((new FailurePage([10 => $summary]))->items)->toBe([$summary])
        ->and(fn () => new FailurePage([$summary, new stdClass()]))->toThrow(InvalidArgumentException::class)
        ->and(fn () => new FailurePage([], ''))->toThrow(InvalidArgumentException::class)
        ->and((new FailurePage([], '0'))->nextCursor)->toBe('0');
});

it('accepts the exact diagnostic byte boundaries and rejects control characters in exception types', function (): void {
    $type = str_repeat('é', 127) . 'x';
    $description = str_repeat('é', 1024);
    $details = new FailureDetails(FailureReason::Handler, $type, $description);
    expect($details->exceptionType)->toBe($type)->and($details->description)->toBe($description);
    foreach (['', "invalid\xff", "type\n", "type\0"] as $invalid) {
        expect(fn () => new FailureDetails(FailureReason::Handler, $invalid))->toThrow(InvalidArgumentException::class);
    }
    expect(fn () => new FailureDetails(FailureReason::Handler, null, "data\0"))
        ->toThrow(InvalidArgumentException::class)
        ->and((new FailureDetails(FailureReason::Handler, 'X', ''))->description)->toBe('');
});

it('preserves transport outcome and causes in exception values', function (): void {
    $original = new RuntimeException('underlying failure');
    $transport = new Componenta\Queue\Exception\TransportException('publication', previous: $original);
    $uncertain = new Componenta\Queue\Exception\IndeterminateOperationException('uncertain', $original);
    $processing = new Componenta\Queue\Exception\ProcessingException(null, $uncertain, $transport);

    expect($transport->outcome)->toBe(Componenta\Queue\OperationOutcome::NotApplied)
        ->and($transport->getCode())->toBe(0)
        ->and($transport->getMessage())->toBe('publication')
        ->and($transport->getPrevious())->toBe($original)
        ->and($uncertain->outcome)->toBe(Componenta\Queue\OperationOutcome::Indeterminate)
        ->and($uncertain->getPrevious())->toBe($original)
        ->and($uncertain->getMessage())->toBe('uncertain')
        ->and($processing->getCode())->toBe(0)
        ->and($processing->getPrevious())->toBe($uncertain)
        ->and($processing->closeError)->toBe($transport);
});
