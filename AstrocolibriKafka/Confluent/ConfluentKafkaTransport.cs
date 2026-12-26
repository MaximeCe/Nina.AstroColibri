/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using Confluent.Kafka;
using ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Confluent {

    /// <summary>
    /// Production <see cref="IKafkaTransport"/> backed by Confluent.Kafka.
    ///
    /// Maps Confluent.Kafka types onto the platform independent DTOs
    /// (<see cref="KafkaAlertMessage"/>, <see cref="TransportResult"/>) and
    /// classifies broker/client errors:
    ///
    /// - transient (transport hiccup, all brokers down, timeout, rebalance,
    ///   unknown topic, ...)  -> <see cref="TransportResultKind.TransientError"/>
    /// - fatal (invalid config, ...) -> <see cref="TransportResultKind.FatalError"/>
    /// - SASL/auth failures (which librdkafka only reports via log lines,
    ///   see <see cref="KafkaAuthErrorDetector"/>) -> FatalError with
    ///   IsAuthError so the caller can fall back to REST quickly.
    ///
    /// This class references Confluent.Kafka and therefore lives OUTSIDE the
    /// platform independent test set (it is only compiled into the plugin).
    /// </summary>
    public class ConfluentKafkaTransport : IKafkaTransport {

        private readonly IConsumer<string, string> consumer;
        private readonly object authSync = new object();
        private string pendingAuthError;
        private int disposed;

        public event Action Connected;
        public event Action<string, int, string> LogEntry; // (facility, level, message)

        public ConfluentKafkaTransport(KafkaConnectionSettings settings, string clientId = null) {
            if (settings == null)
                throw new ArgumentNullException(nameof(settings));

            // ClientConfig has no indexer; it is built from a config map.
            Dictionary<string, string> configMap = new Dictionary<string, string>(settings.ToConsumerConfig());
            if (!string.IsNullOrEmpty(clientId))
                configMap["client.id"] = clientId;

            ClientConfig config = new ClientConfig(configMap) { Debug = "all" };

            ConsumerBuilder<string, string> builder = new ConsumerBuilder<string, string>(config)
                .SetLogHandler(OnLibRdKafkaLog)
                .SetErrorHandler((_, e) => {
                    // Errors are classified in Poll(); the error handler exists
                    // so librdkafka does not treat unexpected errors as fatal.
                })
                .SetPartitionsAssignedHandler((_, assignments) => {
                    // Group join succeeded => broker reachable and credentials
                    // accepted. This is the "connected" signal.
                    try {
                        Connected?.Invoke();
                    } catch (Exception) {
                        // handler bugs must not break the consumer
                    }
                });

            consumer = builder.Build();
            consumer.Subscribe(settings.Topic);
        }

        public TransportResult Poll(TimeSpan timeout) {
            if (Volatile.Read(ref disposed) != 0)
                return TransportResult.Fatal("Kafka transport was disposed.");

            string auth = TakePendingAuthError();
            if (auth != null)
                return TransportResult.Fatal(KafkaAuthErrorDetector.BuildAuthReason(auth), true);

            ConsumeResult<string, string> cr;
            try {
                cr = consumer.Consume(timeout);
            } catch (ConsumeException ex) {
                return ClassifyConsumeError(ex.Error);
            } catch (KafkaException ex) {
                return ClassifyKafkaException(ex);
            } catch (ObjectDisposedException) {
                return TransportResult.Fatal("Kafka consumer was disposed.");
            }

            if (cr == null)
                return TransportResult.Empty();

            if (cr.IsPartitionEOF)
                return TransportResult.Eof();

            return TransportResult.FromMessage(ToDto(cr));
        }

        public void Commit(KafkaAlertMessage message) {
            // Offsets are committed automatically (enable.auto.commit=true in
            // KafkaConnectionSettings.ToConsumerConfig). Explicit commits are
            // not needed; at-least-once redeliveries after a restart are
            // handled by the deduplicator.
        }

        public void Dispose() {
            if (Interlocked.Exchange(ref disposed, 1) != 0)
                return;

            try {
                consumer.Close();
            } catch (Exception) {
                // Close can throw when the consumer was never connected.
            }
        }

        private void OnLibRdKafkaLog(object sender, LogMessage e) {
            try {
                LogEntry?.Invoke(e.Facility, (int)e.Level, e.Message);
            } catch (Exception) {
                // ignore handler bugs
            }

            if (KafkaAuthErrorDetector.IsAuthError(e.Message)) {
                lock (authSync) {
                    if (pendingAuthError == null)
                        pendingAuthError = e.Message;
                }
            }
        }

        private string TakePendingAuthError() {
            lock (authSync) {
                string auth = pendingAuthError;
                pendingAuthError = null;
                return auth;
            }
        }

        private static KafkaAlertMessage ToDto(ConsumeResult<string, string> cr) {
            KafkaAlertMessage dto = new KafkaAlertMessage {
                Topic = cr.Topic,
                Partition = cr.Partition,
                Offset = cr.Offset,
                Key = cr.Message.Key,
                Payload = cr.Message.Value
            };

            // ConsumeResult.Timestamp is obsolete in Confluent.Kafka 2.x;
            // use Message.Timestamp (Confluent.Kafka.Timestamp struct).
            Timestamp ts = cr.Message.Timestamp;
            if (ts.Type != TimestampType.NotAvailable) {
                DateTime utc = ts.UtcDateTime;
                dto.TimestampUtc = utc.Kind == DateTimeKind.Unspecified
                    ? DateTime.SpecifyKind(utc, DateTimeKind.Utc)
                    : utc.ToUniversalTime();
            }

            Headers headers = cr.Message.Headers;
            if (headers != null) {
                foreach (IHeader h in headers) {
                    if (h == null || string.IsNullOrEmpty(h.Key))
                        continue;
                    byte[] bytes = h.GetValueBytes();
                    dto.Headers[h.Key] = bytes == null ? null : Encoding.UTF8.GetString(bytes);
                }
            }

            return dto;
        }

        private static TransportResult ClassifyConsumeError(Error error) {
            if (error == null)
                return TransportResult.Transient("Unknown consume error.");

            string reason = error.Reason ?? ("Kafka error code " + (int)error.Code);

            if (KafkaAuthErrorDetector.IsAuthError(reason))
                return TransportResult.Fatal(KafkaAuthErrorDetector.BuildAuthReason(reason), true);

            if (error.IsFatal)
                return TransportResult.Fatal(reason, false);

            // Everything else (transport, all brokers down, timeout, rebalance,
            // unknown topic, offset out of range, ...) is transient: log and keep going.
            return TransportResult.Transient(reason);
        }

        private static TransportResult ClassifyKafkaException(KafkaException ex) {
            string reason = ex.Message ?? "Kafka exception.";

            if (KafkaAuthErrorDetector.IsAuthError(reason))
                return TransportResult.Fatal(KafkaAuthErrorDetector.BuildAuthReason(reason), true);

            // KafkaException from Consume() covers _TIMED_OUT (no message in
            // time) and other client-side conditions; treat as transient.
            return TransportResult.Transient(reason);
        }
    }
}