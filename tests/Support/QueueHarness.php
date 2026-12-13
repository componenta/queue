<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Support;

use Closure;
use Componenta\Queue\FailedMessageStoreInterface;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\PublisherInterface;
use Componenta\Queue\ReceiverInterface;

final readonly class QueueHarness extends DeliveryHarness
{
    /** @param Closure(): ReceiverInterface $receiverFactory */
    public function __construct(
        PublisherInterface $publisher,
        Closure $receiverFactory,
        public FailedMessageStoreInterface $failures,
        MessageCodecInterface $codec,
    ) {
        parent::__construct($publisher, $receiverFactory, $codec);
    }
}
