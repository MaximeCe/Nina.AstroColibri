/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka {

    /// <summary>
    /// Outcome of one <see cref="IKafkaTransport.Poll"/> call.
    /// </summary>
    public enum TransportResultKind {
        /// <summary>A record was consumed.</summary>
        Message,

        /// <summary>End of partition reached (idle topic); not an error.</summary>
        PartitionEof,

        /// <summary>No record available within the poll timeout.</summary>
        NoMessage,

        /// <summary>
        /// Transient failure (transport hiccup, broker down, timeout,
        /// rebalance, unknown topic, ...). Log and keep running.
        /// </summary>
        TransientError,

        /// <summary>
        /// Fatal failure (auth error, invalid config, ...). The loop must stop
        /// and the caller should fall back (e.g. to REST).
        /// </summary>
        FatalError
    }

    /// <summary>
    /// Result of one transport poll, carrying the consumed record (for
    /// <see cref="TransportResultKind.Message"/>) or the error reason (for the
    /// error kinds).
    /// </summary>
    public class TransportResult {

        public TransportResultKind Kind { get; }

        public KafkaAlertMessage Message { get; }

        /// <summary>Human readable error reason (error kinds only).</summary>
        public string ErrorReason { get; }

        /// <summary>True when the error is an authentication/authorization problem.</summary>
        public bool IsAuthError { get; }

        private TransportResult(TransportResultKind kind, KafkaAlertMessage message, string errorReason, bool isAuthError) {
            Kind = kind;
            Message = message;
            ErrorReason = errorReason;
            IsAuthError = isAuthError;
        }

        public static TransportResult FromMessage(KafkaAlertMessage message) {
            return new TransportResult(TransportResultKind.Message, message, null, false);
        }

        public static TransportResult Eof() {
            return new TransportResult(TransportResultKind.PartitionEof, null, null, false);
        }

        public static TransportResult Empty() {
            return new TransportResult(TransportResultKind.NoMessage, null, null, false);
        }

        public static TransportResult Transient(string reason) {
            return new TransportResult(TransportResultKind.TransientError, null, reason, false);
        }

        public static TransportResult Fatal(string reason, bool isAuthError = false) {
            return new TransportResult(TransportResultKind.FatalError, null, reason, isAuthError);
        }
    }

    /// <summary>
    /// Abstraction over the actual Kafka client (Confluent.Kafka in production,
    /// a fake in unit tests). Implementations must not throw for expected
    /// runtime conditions; they map them onto <see cref="TransportResult"/>.
    /// </summary>
    public interface IKafkaTransport : IDisposable {

        /// <summary>
        /// Raised when the consumer successfully joined its group and got
        /// partition assignments (broker reachable + credentials accepted).
        /// Optional; implementations may leave it unraised.
        /// </summary>
        event Action Connected;

        /// <summary>
        /// Raised with librdkafka log lines (facility, syslog level, message). The
        /// production transport uses this to detect SASL/auth failures,
        /// which librdkafka does not report as fatal exceptions.
        /// </summary>
        event Action<string, int, string> LogEntry; // (facility, level, message)

        /// <summary>
        /// Waits up to <paramref name="timeout"/> for the next record and
        /// returns its outcome. Must be safe to call repeatedly.
        /// </summary>
        TransportResult Poll(TimeSpan timeout);

        /// <summary>
        /// Commits the offset of the given message (called after successful
        /// processing). No-op for auto-commit transports.
        /// </summary>
        void Commit(KafkaAlertMessage message);
    }
}