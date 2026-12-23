namespace I3X4Databricks
{
    using System;
    using System.Collections.Concurrent;
    using System.Collections.Generic;
    using System.Linq;
    using System.Threading;

    /// <summary>
    /// In-memory store for i3X subscriptions. Holds each subscription's monitored elements with their
    /// high-water marks, a monotonic sequence counter, and a bounded queue of pending <see cref="SyncBatch"/>
    /// updates. State is process-local, so the adapter must run as a single replica.
    /// </summary>
    public sealed class SubscriptionStore
    {
        /// <summary>Maximum number of pending batches retained per subscription before overflow.</summary>
        public const int MaxPendingBatches = 1000;

        private readonly ConcurrentDictionary<string, Subscription> _subscriptions = new();

        public Subscription Create(string clientId, string displayName)
        {
            var sub = new Subscription
            {
                SubscriptionId = Guid.NewGuid().ToString(),
                ClientId = clientId,
                DisplayName = displayName
            };

            _subscriptions[sub.SubscriptionId] = sub;
            return sub;
        }

        public bool TryGet(string subscriptionId, out Subscription subscription) =>
            _subscriptions.TryGetValue(subscriptionId ?? string.Empty, out subscription);

        public bool Delete(string subscriptionId)
        {
            if (!_subscriptions.TryRemove(subscriptionId ?? string.Empty, out var subscription))
            {
                return false;
            }

            subscription.CancelStream();
            return true;
        }

        /// <summary>An element registered with a subscription and what has been delivered for it so far.</summary>
        public sealed class MonitoredElement
        {
            private readonly DateTime _registeredUtc = DateTime.UtcNow;
            private readonly Dictionary<string, DateTime> _delivered = new(StringComparer.Ordinal);

            public MonitoredElement(int maxDepth)
            {
                MaxDepth = maxDepth;
            }

            public int MaxDepth { get; }

            /// <summary>
            /// Advances the high-water mark of one of the element's variables. Returns false when the reading
            /// was already delivered or predates the registration.
            /// </summary>
            public bool TryAdvance(string variableId, DateTime timestamp)
            {
                if (timestamp <= _delivered.GetValueOrDefault(variableId, _registeredUtc))
                {
                    return false;
                }

                _delivered[variableId] = timestamp;
                return true;
            }
        }

        /// <summary>Represents a single subscription's mutable state.</summary>
        public sealed class Subscription
        {
            private readonly object _gate = new();
            private readonly List<SyncBatch> _pending = new();
            private long _nextSequence = 1;
            private CancellationTokenSource _streamCts;

            public string SubscriptionId { get; init; }

            public string ClientId { get; init; }

            public string DisplayName { get; init; }

            /// <summary>Monitored elements keyed by element id.</summary>
            public ConcurrentDictionary<string, MonitoredElement> MonitoredElements { get; } = new();

            /// <summary>Serializes polling, so a concurrent sync and stream don't deliver a reading twice.</summary>
            public SemaphoreSlim PollLock { get; } = new(1, 1);

            /// <summary>
            /// Registers a newly opened stream as the sole active stream and ends any previous one. Pass the
            /// returned source back to <see cref="EndStream"/> when the stream ends.
            /// </summary>
            public CancellationTokenSource BeginStream()
            {
                var cts = new CancellationTokenSource();
                Cancel(Interlocked.Exchange(ref _streamCts, cts));
                return cts;
            }

            /// <summary>Clears the active stream registration, unless a newer stream has superseded it.</summary>
            public void EndStream(CancellationTokenSource cts)
            {
                Interlocked.CompareExchange(ref _streamCts, null, cts);
                cts.Dispose();
            }

            public void CancelStream() => Cancel(Interlocked.Exchange(ref _streamCts, null));

            private static void Cancel(CancellationTokenSource cts)
            {
                try
                {
                    cts?.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // The stream ended on its own in the meantime.
                }
            }

            /// <summary>
            /// Stages a new batch of updates. Returns false if the pending queue overflowed (oldest batches
            /// dropped), which the caller surfaces as HTTP 206.
            /// </summary>
            public bool StageBatch(IReadOnlyList<SyncUpdateEntry> updates)
            {
                if (updates.Count == 0)
                {
                    return true;
                }

                lock (_gate)
                {
                    _pending.Add(new SyncBatch(_nextSequence++, updates));

                    bool overflowed = false;
                    while (_pending.Count > MaxPendingBatches)
                    {
                        _pending.RemoveAt(0);
                        overflowed = true;
                    }

                    return !overflowed;
                }
            }

            /// <summary>
            /// Removes all batches up to and including <paramref name="lastSequenceNumber"/>. A negative value
            /// clears the entire queue.
            /// </summary>
            public void Acknowledge(long lastSequenceNumber)
            {
                lock (_gate)
                {
                    if (lastSequenceNumber < 0)
                    {
                        _pending.Clear();
                        return;
                    }

                    _pending.RemoveAll(b => b.SequenceNumber <= lastSequenceNumber);
                }
            }

            /// <summary>Snapshot of the currently pending batches, oldest first.</summary>
            public IReadOnlyList<SyncBatch> PendingSnapshot()
            {
                lock (_gate)
                {
                    return _pending.ToList();
                }
            }
        }
    }
}
