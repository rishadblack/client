<?php

namespace Laraowl\Client;

use GuzzleHttp\Client;
use GuzzleHttp\Exception\BadResponseException;
use GuzzleHttp\Exception\GuzzleException;
use Laraowl\Client\Contracts\Ingest as IngestContract;
use Throwable;

/**
 * @internal
 */
final class HttpIngest implements IngestContract
{
    private bool $shouldDigestWhenBufferIsFull = true;

    public function __construct(
        private string $endpoint,
        private string $token,
        private float $timeout,
        public RecordsBuffer $buffer,
        private ?string $app_url = null,
        private ?Outbox $outbox = null,
        private int $drainPerRequest = 5,
    ) {
        //
    }

    public function write(array $record): void
    {
        $this->buffer->write($record);

        if ($this->shouldDigestWhenBufferIsFull && $this->buffer->full) {
            $this->digest();
        }
    }

    public function writeNow(array $record): void
    {
        $this->transmit([$record]);
    }

    public function flush(): void
    {
        $this->buffer->flush();
    }

    public function ping(): void
    {
        // Ping could be a health check or just ignored for HTTP
    }

    public function shouldDigest(bool $bool = true): void
    {
        $this->shouldDigestWhenBufferIsFull($bool);
    }

    public function shouldDigestWhenBufferIsFull(bool $bool = true): void
    {
        $this->shouldDigestWhenBufferIsFull = $bool;
    }

    public function digest(): void
    {
        $records = $this->buffer->pullRaw();

        if (empty($records)) {
            return;
        }

        $this->transmit($records);
    }

    /**
     * Send every batch kept in the outbox now, ignoring the offline pause.
     *
     * @return int the number of batches sent
     */
    public function sync(?int $limit = null): int
    {
        if ($this->outbox === null) {
            return 0;
        }

        $sent = $this->outbox->drain(fn (array $records) => $this->send($records), $limit);

        if ($this->outbox->isEmpty()) {
            $this->outbox->markOnline();
        }

        return $sent;
    }

    public function outbox(): ?Outbox
    {
        return $this->outbox;
    }

    /**
     * @param  list<array<mixed>>  $records
     */
    private function transmit(array $records): void
    {
        if ($this->outbox === null) {
            $this->send($records);

            return;
        }

        // Offline a moment ago: keep the records locally without waiting on the network.
        if ($this->outbox->isOffline()) {
            $this->outbox->store($records);

            return;
        }

        if (! $this->send($records)) {
            $this->outbox->store($records);

            return;
        }

        // Back online: send a few kept batches too, the rest on later requests or laraowl:sync.
        if (! $this->outbox->isEmpty()) {
            $this->sync($this->drainPerRequest);
        }
    }

    /**
     * @param  list<array<mixed>>  $records
     * @return bool false when the batch should be kept and sent again later
     */
    private function send(array $records): bool
    {
        $client = new Client([
            'base_uri' => $this->endpoint,
            'timeout' => $this->timeout,
            'connect_timeout' => $this->timeout,
        ]);

        try {
            $client->post('/api/records', [
                'headers' => [
                    'Authorization' => 'Bearer '.$this->token,
                    'Accept' => 'application/json',
                ],
                'json' => [
                    'app_url' => $this->app_url,
                    'records' => $records,
                ],
            ]);

            return true;
        } catch (BadResponseException $e) {
            $status = $e->getResponse()->getStatusCode();

            // Server busy or down: keep and retry. Anything else (bad token, bad data) will never pass.
            if ($status >= 500 || $status === 408 || $status === 429) {
                $this->wentOffline($e);

                return false;
            }

            $this->log('error', 'Laraowl Ingest Error: '.$e->getMessage());

            return true;
        } catch (GuzzleException|Throwable $e) {
            $this->wentOffline($e);

            return $this->outbox === null;
        }
    }

    private function wentOffline(Throwable $e): void
    {
        if ($this->outbox === null) {
            $this->log('error', 'Laraowl Ingest Error: '.$e->getMessage());

            return;
        }

        // Log once per offline period, not on every request.
        if (! $this->outbox->isOffline()) {
            $this->log('warning', 'Laraowl is offline, records are kept locally: '.$e->getMessage());
        }

        $this->outbox->markOffline();
    }

    private function log(string $level, string $message): void
    {
        try {
            \Illuminate\Support\Facades\Log::{$level}($message);
        } catch (Throwable) {
            // Logging must never break the app.
        }
    }
}
