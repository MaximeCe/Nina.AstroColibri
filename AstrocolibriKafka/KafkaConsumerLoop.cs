/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// The resilient Kafka consume loop.
    ///
    /// Responsibilities (all platform independent, all unit testable):
    /// - poll the transport and classify outcomes,
    /// - adapt JSON payloads via <see cref="KafkaAlertAdapter"/> (malformed
    ///   records are reported and skipped, never crash the loop),
    /// - dedupe on the dedupe_key header (<see cref="KafkaAlertDeduplicator"/>),
    /// - keep running on transient errors (EOF, transport failure,
    ///   all-brokers-down, timeout, rebalance),
    /// - stop and report on fatal errors (auth/config) so the caller can fall
    ///   back to REST.
    ///
    /// The actual Kafka client lives behind <see cref="IKafkaTransport"/>;
    /// tests inject a fake transport and drive <see cref="Run"/> (or
    /// <see cref="ProcessResult"/> directly) without any native library.
    /// </summary>
    public class KafkaConsumerLoop {

        /// <summary>Default per-poll timeout.</summary>
        public static readonly TimeSpan DefaultPollTimeout = TimeSpan.FromMilliseconds(500);

        private readonly IKafkaTransport transport;
        private readonly KafkaAlertDeduplicator deduplicator;
        private readonly TimeSpan pollTimeout;

        private CancellationTokenSource cts;
        private Task loopTask;

        private long messagesReceived;
        private long alertsDispatched;
        private long duplicatesSkipped;
        private long malformedSkipped;
        private long transientErrors;

        /// <summary>
        /// Raised for every adapted, non-duplicate alert. Handlers must not
        /// throw (the NINA-side glue catches everything internally).
        /// </summary>
        public event Action<KafkaAlertEvent> AlertReceived;

        /// <summary>
        /// Raised for every raw consumed record (before adaptation). Used by
        /// the smoke test to capture payload samples.
        /// </summary>
        public event Action<KafkaAlertMessage> RawMessageReceived;

        /// <summary>Raised with a reason when a record could not be adapted.</summary>
        public event Action<string> MalformedPayload;

        /// <summary>Raised with a reason on transient errors; the loop keeps running.</summary>
        public event Action<string> TransientErrorOccurred;

        /// <summary>
        /// Raised with (reason, isAuthError) on fatal errors; the loop stops
        /// afterwards.
        /// </summary>
        public event Action<string, bool> FatalErrorOccurred;

        public KafkaConsumerLoop(IKafkaTransport transport)
            : this(transport, new KafkaAlertDeduplicator(), DefaultPollTimeout) {
        }

        public KafkaConsumerLoop(IKafkaTransport transport, KafkaAlertDeduplicator deduplicator, TimeSpan pollTimeout) {
            this.transport = transport ?? throw new ArgumentNullException(nameof(transport));
            this.deduplicator = deduplicator ?? throw new ArgumentNullException(nameof(deduplicator));
            this.pollTimeout = pollTimeout <= TimeSpan.Zero ? DefaultPollTimeout : pollTimeout;
        }

        /// <summary>True while the background loop is running.</summary>
        public bool IsRunning {
            get {
                Task t = loopTask;
                return t != null && !t.IsCompleted;
            }
        }

        public long MessagesReceived => Interlocked.Read(ref messagesReceived);
        public long AlertsDispatched => Interlocked.Read(ref alertsDispatched);
        public long DuplicatesSkipped => Interlocked.Read(ref duplicatesSkipped);
        public long MalformedSkipped => Interlocked.Read(ref malformedSkipped);
        public long TransientErrorCount => Interlocked.Read(ref transientErrors);

        /// <summary>
        /// Starts the loop on a background task.
        /// </summary>
        public void Start() {
            if (IsRunning)
                return;

            cts = new CancellationTokenSource();
            CancellationToken token = cts.Token;
            loopTask = Task.Run(() => Run(token));
        }

        /// <summary>
        /// Stops the loop and waits for the background task (bounded).
        /// </summary>
        public void Stop() {
            try {
                cts?.Cancel();
            } catch (ObjectDisposedException) {
                // already disposed; nothing to cancel
            }

            Task t = loopTask;
            if (t != null) {
                try {
                    t.Wait(TimeSpan.FromSeconds(5));
                } catch (AggregateException) {
                    // loop observed cancellation; nothing to do
                }
            }
        }

        /// <summary>
        /// The consume loop. Runs until the token is cancelled or a fatal
        /// error occurs. Transient errors are reported and skipped.
        /// </summary>
        public void Run(CancellationToken token) {
            while (!token.IsCancellationRequested) {
                TransportResult result;
                try {
                    result = transport.Poll(pollTimeout);
                } catch (Exception ex) {
                    // A transport that throws instead of reporting is treated
                    // as transient; the loop must survive it.
                    result = TransportResult.Transient("Poll threw: " + ex.Message);
                }

                ProcessResult(result);

                if (result != null && result.Kind == TransportResultKind.FatalError)
                    return;
            }
        }

        /// <summary>
        /// Handles one poll result. Returns the number of alerts dispatched
        /// (0 or 1). Exposed for unit tests.
        /// </summary>
        public int ProcessResult(TransportResult result) {
            if (result == null)
                return 0;

            switch (result.Kind) {
                case TransportResultKind.Message:
                    return ProcessMessage(result.Message);

                case TransportResultKind.PartitionEof:
                case TransportResultKind.NoMessage:
                    // Expected on an idle topic; not worth a log line.
                    return 0;

                case TransportResultKind.TransientError:
                    Interlocked.Increment(ref transientErrors);
                    SafeInvoke(TransientErrorOccurred, result.ErrorReason ?? "Transient Kafka error.");
                    return 0;

                case TransportResultKind.FatalError:
                    SafeInvoke(FatalErrorOccurred, result.ErrorReason ?? "Fatal Kafka error.", result.IsAuthError);
                    return 0;

                default:
                    return 0;
            }
        }

        private int ProcessMessage(KafkaAlertMessage message) {
            if (message == null)
                return 0;

            Interlocked.Increment(ref messagesReceived);
            SafeInvoke(RawMessageReceived, message);

            if (!KafkaAlertAdapter.TryAdapt(message, out KafkaAlertEvent ev, out string error)) {
                Interlocked.Increment(ref malformedSkipped);
                SafeInvoke(MalformedPayload, error ?? "Malformed Kafka payload.");
                return 0;
            }

            if (!deduplicator.TryRegister(ev.DedupeKey)) {
                Interlocked.Increment(ref duplicatesSkipped);
                return 0;
            }

            Interlocked.Increment(ref alertsDispatched);
            SafeInvoke(AlertReceived, ev);
            return 1;
        }

        private static void SafeInvoke<T>(Action<T> handler, T arg) {
            if (handler == null)
                return;
            try {
                handler(arg);
            } catch (Exception) {
                // Handler bugs must not kill the consume loop. The NINA-side
                // handlers catch internally; this is the last resort.
            }
        }

        private static void SafeInvoke<T1, T2>(Action<T1, T2> handler, T1 a1, T2 a2) {
            if (handler == null)
                return;
            try {
                handler(a1, a2);
            } catch (Exception) {
                // see SafeInvoke<T>
            }
        }
    }
}