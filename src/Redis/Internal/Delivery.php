<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis\Internal;

use Closure;
use Componenta\Queue\DeliveryInterface;
use Componenta\Queue\DeliveryMetadata;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\Internal\NonCopyableCapability;
use Componenta\Queue\RawMessage;
use Override;

/** @internal Owns the reservation for one Redis stream entry. */
final class Delivery implements DeliveryInterface
{
    use NonCopyableCapability;

    private string $state = 'active';

    /**
     * @param array{id: string, fields: array<string, string>} $entry
     * @param ?Closure(bool): void $finished
     */
    public function __construct(
        private readonly Store $store,
        private readonly array $entry,
        private readonly string $consumer,
        private readonly RawMessage $raw,
        private readonly DeliveryMetadata $metadata,
        private ?Closure $finished,
    ) {
    }

    #[Override]
    public function raw(): RawMessage
    {
        return $this->raw;
    }

    #[Override]
    public function metadata(): DeliveryMetadata
    {
        return $this->metadata;
    }

    #[Override]
    public function lease(): null
    {
        return null;
    }

    #[Override]
    public function acknowledge(): void
    {
        $this->settle();
    }

    #[Override]
    public function retry(int $delayMilliseconds): void
    {
        $this->settle(delay: $delayMilliseconds);
    }

    #[Override]
    public function fail(FailureDetails $failure): void
    {
        $this->settle(failure: $failure);
    }

    public function close(): void
    {
        if ($this->state === 'active') {
            $this->state = 'closed';
            $this->finished = null;
        }
    }

    private function settle(?int $delay = null, ?FailureDetails $failure = null): void
    {
        if ($this->state === 'lost') {
            throw new DeliveryLostException('The Redis delivery no longer owns its reservation.');
        }
        if ($this->state === 'indeterminate') {
            throw new IndeterminateOperationException('The prior Redis settlement outcome is unknown.');
        }
        if ($this->state !== 'active') {
            throw new DeliveryStateException('The Redis delivery is no longer active.');
        }

        try {
            $this->store->settle($this->entry, $this->consumer, $this->metadata, $delay, $failure);
        } catch (DeliveryLostException $error) {
            $this->finish('lost', true);
            throw $error;
        } catch (IndeterminateOperationException $error) {
            $this->finish('indeterminate', true);
            throw $error;
        }

        $this->finish('settled', false);
    }

    private function finish(string $state, bool $invalidateReceiver): void
    {
        $this->state = $state;
        $finished = $this->finished;
        $this->finished = null;
        $finished?->__invoke($invalidateReceiver);
    }
}
