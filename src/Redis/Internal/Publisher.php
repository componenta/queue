<?php

declare(strict_types=1);

namespace Componenta\Queue\Redis\Internal;

use Componenta\Queue\Message;
use Componenta\Queue\PublisherInterface;
use Override;

/** @internal */
final readonly class Publisher implements PublisherInterface
{
    public function __construct(private Store $store)
    {
    }

    #[Override]
    public function publish(Message $message, int $delayMilliseconds = 0): void
    {
        $this->store->publish($message, $delayMilliseconds);
    }
}
