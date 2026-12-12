<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Integration\Redis {
    /** Native time functions are replaced only in the isolated receiver test. */
    final class ReceiverWait
    {
        public static int $now = 0;
        public static array $pauses = [];
    }
}

namespace Componenta\Clock {
    use Componenta\Queue\Tests\Integration\Redis\ReceiverWait;

    function hrtime(bool $as_number = false): int
    {
        return ReceiverWait::$now;
    }
}

namespace Componenta\Queue\Redis\Internal {
    use Componenta\Queue\Tests\Integration\Redis\ReceiverWait;

    function usleep(int $microseconds): void
    {
        if (count(ReceiverWait::$pauses) >= 3) {
            throw new \RuntimeException('The receiver exceeded the expected polling budget.');
        }
        ReceiverWait::$pauses[] = $microseconds;
        // Simulate waking 999 ns late, leaving a fractional microsecond.
        ReceiverWait::$now += $microseconds * 1_000 + 999;
    }
}

namespace {
    use Componenta\Queue\Codec\JsonMessageCodec;
    use Componenta\Queue\MessageLimits;
    use Componenta\Queue\Redis\RedisQueue;
    use Componenta\Queue\Tests\Integration\Redis\ReceiverWait;
    use Componenta\Redis\Transport\PredisExecutor;

    require dirname(__DIR__, 3) . '/vendor/autoload.php';

    $executor = new PredisExecutor([
        'host' => '127.0.0.1',
        'port' => (int) getenv('COMPONENTA_TEST_REDIS_PORT'),
        'timeout' => 2,
        'read_write_timeout' => 2,
    ]);
    $queue = new RedisQueue($executor, $argv[1], new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8)));
    $receiver = $queue->receiver();
    $pauses = [];
    try {
        foreach ([0, 21] as $wait) {
            if ($receiver->receive($wait) !== null) {
                throw new RuntimeException('Unexpected delivery on an empty queue.');
            }
            $pauses[] = ReceiverWait::$pauses;
        }
        echo json_encode($pauses, JSON_THROW_ON_ERROR);
    } finally {
        $receiver->close();
        $executor->close();
    }
}
