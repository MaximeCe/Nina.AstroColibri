/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

using System;
using System.Collections.Generic;

namespace ChristophNieswand.NINA.Astrocolibri.AstrocolibriKafka.Tests {

    /// <summary>
    /// In-memory <see cref="IKafkaTransport"/> for unit tests. Scripts a
    /// queue of outcomes; no network, no native library.
    /// </summary>
    public class FakeKafkaTransport : IKafkaTransport {

        private readonly Queue<TransportResult> outcomes = new Queue<TransportResult>();
        private readonly List<KafkaAlertMessage> committed = new List<KafkaAlertMessage>();

        public event Action Connected;
        public event Action<string, int, string> LogEntry;

        public int PollCount;
        public bool ThrowOnPoll;

        /// <summary>Queues one outcome for the next Poll() call.</summary>
        public FakeKafkaTransport Enqueue(TransportResult result) {
            outcomes.Enqueue(result);
            return this;
        }

        /// <summary>Queues a consumed record with the given payload/headers.</summary>
        public FakeKafkaTransport EnqueueMessage(string payload, Dictionary<string, string> headers = null,
                string topic = KafkaTopics.AllJson, string key = null) {
            KafkaAlertMessage msg = new KafkaAlertMessage {
                Topic = topic,
                Partition = 0,
                Offset = outcomes.Count,
                TimestampUtc = new DateTime(2026, 12, 26, 12, 0, 0, DateTimeKind.Utc),
                Key = key,
                Payload = payload
            };
            if (headers != null) {
                foreach (KeyValuePair<string, string> kv in headers)
                    msg.Headers[kv.Key] = kv.Value;
            }
            return Enqueue(TransportResult.FromMessage(msg));
        }

        public TransportResult Poll(TimeSpan timeout) {
            PollCount++;
            if (ThrowOnPoll)
                throw new InvalidOperationException("fake transport failure");
            return outcomes.Count > 0 ? outcomes.Dequeue() : TransportResult.Empty();
        }

        public void Commit(KafkaAlertMessage message) {
            committed.Add(message);
        }

        public IReadOnlyList<KafkaAlertMessage> Committed => committed;

        /// <summary>Raises the Connected event (simulates a successful group join).</summary>
        public void RaiseConnected() {
            Connected?.Invoke();
        }

        /// <summary>Raises a librdkafka log line (simulates broker logging).</summary>
        public void RaiseLog(string facility, int level, string message) {
            LogEntry?.Invoke(facility, level, message);
        }

        public void Dispose() {
            // nothing to release
        }
    }
}